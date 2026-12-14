"""Local process-exit model. The two SQLite files deliberately commit separately."""
import os, sqlite3, subprocess, sys, tempfile, unittest
from pathlib import Path

def simulate(where):
    sink=sqlite3.connect("history.db")
    store=sqlite3.connect("checkpoint.db")
    sink.execute("create table if not exists history (event integer)")
    store.execute("create table if not exists cp (k integer primary key, pos integer)")
    pos=store.execute("select pos from cp where k=1").fetchone()
    if pos is None:
        store.execute("insert into cp values(1,0)")
        store.commit()
    elif pos==(1,):
        return
    def cut(name):
        if name==where: os._exit(77)
    cut("before_write")
    sink.execute("insert into history values(1)")
    cut("during_write")
    sink.execute("insert into history values(2)")
    sink.commit()
    cut("after_write")
    store.execute("update cp set pos=1 where k=1")
    cut("during_save")
    store.commit()
    cut("after_save")

class Restart(unittest.TestCase):
    def test_boundaries(self):
        for point,expected in [('before_write',[]),('during_write',[]),('after_write',[1,2]),
                               ('during_save',[1,2]),('after_save',[1,2])]:
            with self.subTest(point=point),tempfile.TemporaryDirectory() as path:
                def run(p):
                    return subprocess.run([sys.executable,str(Path(__file__).resolve()),p],cwd=path).returncode
                def read(db,q):
                    db=sqlite3.connect(Path(path)/db)
                    try:return [r[0] for r in db.execute(q)]
                    finally:db.close()
                self.assertEqual(run(point),77)
                self.assertEqual(read('history.db','select event from history order by rowid'),expected)
                self.assertEqual(read('checkpoint.db','select pos from cp'),[int(point=='after_save')])
                self.assertEqual(run('resume'),0)
                duplicate=point in ('after_write','during_save')
                self.assertEqual(read('history.db','select event from history order by rowid'),[1,2]*(1+duplicate))
                self.assertEqual(read('checkpoint.db','select pos from cp'),[1])

if __name__=='__main__':simulate(sys.argv[1])
