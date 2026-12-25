import hashlib, json, pathlib, sqlite3, tarfile, io, os, subprocess, time, uuid, threading

class LibraryStorage:
    def __init__(self, provider):
        self.provider = str(provider)
        self.source = {"apple":"Apple","tmdb":"TMDB","tvdb":"TheTVDB","trakt":"Trakt","tvmaze":"TVMaze","discovery":"Discovery"}[self.provider]
        self.lock = threading.RLock()
        self.db = sqlite3.connect(os.path.join(os.environ.get('RUNNER_TEMP','/tmp'),f'library-{uuid.uuid4().hex}.sqlite'),check_same_thread=False)
        self.db.execute('CREATE TABLE records (path TEXT PRIMARY KEY, data BLOB NOT NULL, dirty INTEGER DEFAULT 0)')
        receipt=json.loads(pathlib.Path('migration-v2/receipt.json').read_text())
        assert receipt['format']=='tar-gzip-v2'
        assert sum(p['count'] for p in receipt['partitions'])==receipt['file_count']
        self.prefix='config/programme-library/'
        for i,p in enumerate(receipt['partitions']):
            archive=pathlib.Path('library-shards-v2')/p['file']
            with archive.open('rb') as f:
                if hashlib.file_digest(f,'sha256').hexdigest()!=p['sha256']: raise RuntimeError(f'Checksum mismatch: {archive}')
            self.ingest(archive,p['count'])
            if i%50==0: print(f'Indexed archive {i+1}/{len(receipt["partitions"])}',flush=True)
        for archive in sorted(pathlib.Path('library-updates').glob('discovery/*.tar.gz')): self.ingest(archive)
        if self.provider != "discovery":
            for archive in sorted(pathlib.Path("library-updates").glob(f"{self.provider}/*.tar.gz")): self.ingest(archive)
    def accepts(self, name):
        if not name.startswith(self.prefix): return False
        relative = name[len(self.prefix):]
        if relative == 'index.json' or relative.startswith('inventory/'):
            return True
        if self.provider == 'discovery':
            # Discovery owns historical records, identities and inventory, not external collector records.
            parts = relative.split('/')
            if len(parts) >= 2 and parts[-2] in ('Apple','TMDB','TheTVDB','Trakt','TVMaze') and parts[-1] == 'metadata.json':
                return False
            if parts[-1] in {f'{p}-strict-v3.json' for p in ('apple','tmdb','tvdb','trakt','tvmaze')}:
                return False
            return relative.endswith('.json')
        return name.endswith(f'/{self.source}/metadata.json') or name.endswith(f'/progress/{self.provider}-strict-v3.json')
    def exists(self, path):
        with self.lock:
            return self.db.execute('SELECT 1 FROM records WHERE path=?',(str(path),)).fetchone() is not None
    def paths(self, prefix=None):
        prefix = str(prefix or self.prefix)
        with self.lock:
            return [r[0] for r in self.db.execute('SELECT path FROM records WHERE substr(path,1,?)=? ORDER BY path',(len(prefix),prefix))]
    def save_inventory(self, records, partitions, manifest_extra=None):
        # Caller supplies the original partition naming scheme; publish index and partitions together.
        merged = {}
        for part, rows in partitions.items():
            if not part.startswith('inventory/') or '..' in pathlib.PurePosixPath(part).parts:
                raise ValueError('Invalid inventory partition')
            if merged.keys() & rows.keys(): raise ValueError('Duplicate inventory keys')
            merged.update(rows)
        if merged != records: raise ValueError('Inventory partition mismatch')
        with self.lock:
            for part, rows in partitions.items(): self.save(self.prefix+part,rows)
            manifest = dict(self.read(self.prefix+'index.json',{}))
            manifest.update(manifest_extra or {})
            manifest['partitions'] = sorted(partitions)
            manifest['count'] = len(records)
            self.save(self.prefix+'index.json',manifest)
    def ingest(self,archive,count=None):
        n=0
        with tarfile.open(archive,'r|gz') as t:
            for m in t:
                n+=1
                if not m.isfile() or not m.name.startswith(self.prefix) or '..' in pathlib.PurePosixPath(m.name).parts: raise RuntimeError(f'Invalid member {m.name}')
                if self.accepts(m.name):
                    self.db.execute('INSERT OR REPLACE INTO records VALUES (?,?,0)',(m.name,t.extractfile(m).read()))
        if count is not None and n!=count: raise RuntimeError(f'Count mismatch {archive}')
        self.db.commit()
    def read(self,path,default=None):
        with self.lock:
            row=self.db.execute('SELECT data FROM records WHERE path=?',(str(path),)).fetchone()
            return json.loads(row[0]) if row else default
    def save(self,path,value):
        name=str(path)
        if not name.startswith(self.prefix) or '..' in pathlib.PurePosixPath(name).parts or not self.accepts(name):
            raise ValueError(f'Invalid or unowned record: {name}')
        data=json.dumps(value,ensure_ascii=False,separators=(',',':')).encode()
        with self.lock:
            self.db.execute('INSERT INTO records VALUES (?,?,1) ON CONFLICT(path) DO UPDATE SET data=excluded.data,dirty=1 WHERE records.data != excluded.data',(name,data))
    def inventory(self):
        manifest=self.read(self.prefix+'index.json'); records={}
        if not manifest: raise RuntimeError('Missing inventory index')
        for part in manifest['partitions']:
            rows=self.read(self.prefix+part)
            if rows is None: raise RuntimeError(f'Missing inventory partition {part}')
            records.update(rows)
        return records
    def checkpoint(self):
        with self.lock:
            rows=self.db.execute('SELECT path,data FROM records WHERE dirty=1 ORDER BY path').fetchall()
            if not rows:return
            folder=pathlib.Path('library-updates')/self.provider; folder.mkdir(parents=True,exist_ok=True)
            paths=[]
            for start in range(0,len(rows),500):
                p=folder/f'{time.time_ns():020d}-{uuid.uuid4().hex}.tar.gz'
                with tarfile.open(p,'w:gz') as t:
                    for name,data in rows[start:start+500]:
                        m=tarfile.TarInfo(name);m.size=len(data);t.addfile(m,io.BytesIO(data))
                if p.stat().st_size>=50*1024*1024: raise RuntimeError('Oversized checkpoint')
                paths.append(str(p))
            def git(*args):subprocess.run(['git',*args],check=True)
            git('add','--',*paths);git('commit','-m',f'Checkpoint {self.provider} compressed library [skip ci]')
            branch=os.environ['TARGET_BRANCH']
            for attempt in range(8):
                if subprocess.run(['git','push','origin','HEAD:'+branch]).returncode==0:
                    self.db.execute('UPDATE records SET dirty=0');self.db.commit();print(f'Checkpoint saved: {len(rows)} records',flush=True);return
                git('pull','--rebase','origin',branch);time.sleep(2+attempt)
            raise RuntimeError('Checkpoint push failed')
