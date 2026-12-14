"""Run with python verify.py from the unzipped directory. No MySQL required."""
import os, pathlib, re, subprocess, sys, tempfile
import pyarrow as pa

root = pathlib.Path(__file__).resolve().parent
os.chdir(root)
code = '\n'.join(re.findall(r'```python\n(.*?)```', pathlib.Path('README.md').read_text(), re.S))
compile(code, 'README', 'exec')
bad = [
    'source.open(orders)',
    'source.open(orders, start="latest")',
    'bf.FilePosition("bin.000042", 999)',
    'bf.Subscription(tables={"shop.orders": "id"})',
    'bf.MySQL(dsn="dummy", server_id=1)',
    'pipeline = bf.Pipeline(source=source, subscription=orders, initial_start=first, sink=object(), checkpoint=SQLiteStore("x", key="k"))',
    'SQLiteStore("x", key="k").save(None)',
    'def mutate(c: bf.ChangeSet) -> None: c.next_checkpoint = b"bad"',
]
with tempfile.TemporaryDirectory(dir=root) as td:
    path = pathlib.Path(td) / 'examples.py'
    def check():
        return subprocess.run([sys.executable, '-m', 'mypy', '--strict', '--no-pretty', 'binflow', str(path)],capture_output=True,text=True)
    path.write_text(code)
    result = check()
    assert result.returncode == 0, result.stdout + result.stderr
    print(result.stdout.strip())
    path.write_text(code + '\n' + '\n'.join(bad))
    result = check()
    lines = [int(x) for x in re.findall(r'examples.py:(\d+): error:', result.stdout)]
    assert result.returncode == 1 and set(lines) == set(range(code.count('\n')+2,code.count('\n')+2+len(bad))), result.stdout
    print('Invalid examples rejected:',len(bad))

def rb(fields, rows):
    return pa.RecordBatch.from_pylist(rows, schema=pa.schema([pa.field(k,t,nullable) for k,t,nullable in fields]))

def table(t, ops):
    return rb([('op',pa.uint8(),False),('before',t,True),('after',t,True)],
              [dict(op=op,before=before,after=after) for op,before,after in ops])

orders = pa.struct([pa.field('id',pa.uint32(),False),pa.field('status',pa.string())])
items = pa.struct([pa.field('id',pa.uint32(),False),pa.field('order_id',pa.uint32(),False)])
a = dict(id=7,status=None)
b = dict(id=8,status='paid')
batches = [table(orders,[(1,None,a),(2,a,b),(3,b,None)]),table(items,[(1,None,dict(id=12,order_id=7))])]
sf = [('tx_index',pa.uint64(),False),('batch_id',pa.uint32(),False),('offset',pa.uint64(),False),('length',pa.uint64(),False)]
tf = [('tx_key',pa.binary(),False),('first_span',pa.uint64(),False),('span_count',pa.uint64(),False)]
def index(fields, rows):
    return rb(fields,[dict(zip([k for k,_,_ in fields],row)) for row in rows])
spans = index(sf,[(0,0,0,1),(0,1,0,1),(0,0,1,1),(1,0,2,1)])
tx = index(tf,[(b'T1',0,3),(b'T2',3,1)])
for batch in [*batches,spans,tx]:
    batch.validate(full=True)
actual=[]
for i,meta in enumerate(tx.to_pylist()):
    for part in spans.slice(meta['first_span'],meta['span_count']).to_pylist():
        assert part['tx_index']==i
        tab=part['batch_id']
        rows=batches[tab].slice(part['offset'],part['length'])
        assert rows.num_rows==part['length']
        actual.extend((i,tab,op) for op in rows.column('op').to_pylist())
assert actual==[(0,0,1),(0,1,1),(0,0,2),(1,0,3)]
before,after = batches[0].column('before'),batches[0].column('after')
assert not before[0].is_valid and after[0].is_valid and not after[0]['status'].is_valid
assert before[1]['id'].as_py()==7 and after[1]['id'].as_py()==8
assert before[2].is_valid and not after[2].is_valid
assert index(tf,[(b'T3',0,0)]).num_rows==1 and index(sf,[]).num_rows==0
assert index(tf,[]).num_rows==0
print('Arrow checks passed:', pa.__version__)
