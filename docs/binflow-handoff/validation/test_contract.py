import unittest
from types import SimpleNamespace as Obj
from hypothesis import given,settings,strategies as st
from oracle import TX, SP, pa, unpack, require

image=pa.struct([pa.field('id',pa.uint32(),False),pa.field('s',pa.string())])
DATA=pa.schema([pa.field('op',pa.uint8(),False),pa.field('before',image),pa.field('after',image)])
def rb(values,schema):
    return pa.RecordBatch.from_pylist(values,schema=schema)

def pack(txs):
    # Fixture writer for two tables. One span per selected row is always valid.
    tables={}; idx=[]; spans=[]
    for i,(key,rows) in enumerate(txs):
        idx.append(dict(tx_key=key,first_span=len(spans),span_count=len(rows)))
        for db,t,op,b,a in rows:
            bucket=tables.setdefault(t,[])
            spans.append(dict(tx_index=i,batch_id=list(tables).index(t),offset=len(bucket),length=1))
            bucket.append(dict(op=op,before=b,after=a))
    batches=tuple(Obj(database='shop',table=t,data=rb(rows,DATA)) for t,rows in tables.items())
    return Obj(ddl=None,batches=batches,transactions=rb(idx,TX),spans=rb(spans,SP),next_checkpoint=b'cp'+txs[-1][0])

def record(t,op,i,s):
    return ('shop',t,op,None if op==1 else dict(id=i,s=None),
            None if op==3 else dict(id=(i+1)%2**32,s=s))
event=st.builds(record,st.sampled_from(['A','B','excluded']),st.integers(1,3),
                st.one_of(st.sampled_from([0,2**32-1]),st.integers(0,2**32-1)),
                st.one_of(st.none(),st.sampled_from(['','東京','🍣','a\x00b']),st.text(max_size=8)))

def flatten(txs):
    return [((key,i),value) for key,rows in txs for i,value in enumerate(rows)]
def replay(expected,delivered):
    dedup={}
    for key,row in delivered:
        if key in dedup: require(dedup[key]==row,'conflicting duplicate')
        dedup[key]=row
    require(list(dedup.items())==expected,'loss or reordering')

class Contract(unittest.TestCase):
    @settings(max_examples=300,derandomize=True,deadline=None)
    @given(st.lists(st.lists(event,max_size=6),min_size=1,max_size=7),st.integers(1,4))
    def test_random(self,source,cap):
        ref=[(bytes([i+1]),[r for r in rs if r[1]!='excluded']) for i,rs in enumerate(source)]
        output=[tx for j in range(0,len(ref),cap) for tx in unpack(pack(ref[j:j+cap]))]
        self.assertEqual(output,ref)
        expected=flatten(ref)
        for j in range(0,len(ref),cap):
            prefix=flatten(output[:j]); current=flatten(output[j:j+cap])
            # Resume with single-transaction groups, including empty transactions.
            resumed=flatten([unpack(pack([tx]))[0] for tx in ref[j:]])
            for k in range(len(current)+1):
                replay(expected,prefix+current[:k]+resumed)
            replay(expected,prefix+current+flatten(output[j+cap:]))
    def test_ddl(self):
        c=pack([(b't',[])])
        c.transactions=rb([],TX)
        c.ddl=Obj(database='shop',sql=b'ALTER TABLE t RENAME COLUMN x TO y',charset_id=45,filename='b.1',end_position=120)
        self.assertEqual(unpack(c),[('ddl','shop',c.ddl.sql,45,'b.1',120)])
    def test_multispan(self):
        ref=[(b't',[record('A',1,2,'x'),record('A',2,3,None)])]
        c=pack(ref)
        c.transactions=rb([dict(tx_key=b't',first_span=0,span_count=1)],TX)
        c.spans=rb([dict(tx_index=0,batch_id=0,offset=0,length=2)],SP)
        self.assertEqual(unpack(c),ref)
    def test_mutations(self):
        ref=[(b't',[record('A',1,1,None),record('B',2,2,'x'),record('A',3,3,None)]),(b'u',[])]
        for kind in ['overlap','offset','missing','tx_index','zero','key','ddl','op','null','order','orphan','checkpoint']:
            with self.subTest(kind=kind), self.assertRaises(AssertionError):
                c=pack(ref); s=c.spans.to_pylist(); t=c.transactions.to_pylist()
                a=c.batches[0].data.to_pylist()
                if kind=='overlap':s[2]['offset']=0
                if kind=='offset':s[0]['offset']=20
                if kind=='missing':s.pop()
                if kind=='tx_index':s[1]['tx_index']=1
                if kind=='zero':s[0]['length']=0
                if kind=='key':t[1]['tx_key']=b't'
                if kind=='ddl':c.ddl=True
                if kind=='op':a[0]['op']=2
                if kind=='null':a[0]['after']=None
                if kind=='order':s[0],s[1]=s[1],s[0]
                if kind=='orphan':a.append(a[0])
                if kind=='checkpoint':c.next_checkpoint=b''
                c.batches[0].data=rb(a,DATA);c.spans=rb(s,SP);c.transactions=rb(t,TX)
                self.assertEqual(unpack(c),ref)
    def test_early_save_loses_rows(self):
        with self.assertRaises(AssertionError):
            replay([(('t',0),'a'),(('t',1),'b')],[(('t',0),'a')])
    def test_conflicting_duplicate(self):
        with self.assertRaises(AssertionError):
            replay([(('t',0),'a')],[(('t',0),'a'),(('t',0),'b')])
