import hashlib, json, pathlib, sqlite3, tarfile, io, os, subprocess, time, uuid, threading

class LibraryStorage:
    def __init__(self, provider):
        self.provider = provider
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
        for archive in sorted(pathlib.Path('library-updates').glob(f'{provider}/*.tar.gz')): self.ingest(archive)
    def ingest(self,archive,count=None):
        n=0
        with tarfile.open(archive,'r|gz') as t:
            for m in t:
                n+=1
                if not m.isfile() or not m.name.startswith(self.prefix) or '..' in pathlib.PurePosixPath(m.name).parts: raise RuntimeError(f'Invalid member {m.name}')
                if m.name==self.prefix+'index.json' or m.name.startswith(self.prefix+'inventory/') or m.name.endswith(f'/{self.provider.capitalize()}/metadata.json') or m.name.endswith(f'/progress/{self.provider}-strict-v3.json'):
                    self.db.execute('INSERT OR REPLACE INTO records VALUES (?,?,0)',(m.name,t.extractfile(m).read()))
        if count is not None and n!=count: raise RuntimeError(f'Count mismatch {archive}')
        self.db.commit()
    def read(self,path,default=None):
        with self.lock:
            row=self.db.execute('SELECT data FROM records WHERE path=?',(str(path),)).fetchone()
            return json.loads(row[0]) if row else default
    def save(self,path,value):
        data=json.dumps(value,ensure_ascii=False,separators=(',',':')).encode()
        with self.lock:
            self.db.execute('INSERT OR REPLACE INTO records VALUES (?,?,1)',(str(path),data))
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
