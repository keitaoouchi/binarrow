"""Slow, test-only independent reader for the public ChangeSet shape."""
import pyarrow as pa

TX = pa.schema([pa.field(k, t, nullable=False) for k,t in
                [('tx_key',pa.binary()),('first_span',pa.uint64()),('span_count',pa.uint64())]])
SP = pa.schema([pa.field(k,t,nullable=False) for k,t in
                [('tx_index',pa.uint64()),('batch_id',pa.uint32()),('offset',pa.uint64()),('length',pa.uint64())]])

def require(ok, reason):
    if not ok:
        raise AssertionError(reason)

def unpack(c):
    require(isinstance(c.next_checkpoint, bytes) and c.next_checkpoint, 'checkpoint')
    for data, schema in [(c.transactions,TX),(c.spans,SP)]:
        data.validate(full=True)
        require(data.schema.equals(schema) and not any(a.null_count for a in data.columns),'index schema')
    tx, spans = c.transactions.to_pylist(), c.spans.to_pylist()
    if c.ddl is not None:
        require(not tx and not spans and not c.batches, 'mixed DDL')
        return [('ddl',c.ddl.database,c.ddl.sql,c.ddl.charset_id,c.ddl.filename,c.ddl.end_position)]
    require(tx and len(set(t['tx_key'] for t in tx))==len(tx),'missing or duplicate tx')
    seen=set()
    rows=[]
    for batch in c.batches:
        d=batch.data
        d.validate(full=True)
        require(d.num_rows and d.schema.names==['op','before','after'],'empty batch or columns')
        op,b,a=d.schema
        require(op.type==pa.uint8() and not op.nullable and not d.column(0).null_count,'op')
        require(b.nullable and a.nullable and pa.types.is_struct(b.type) and b.type==a.type,'image type')
        rows.append(d.to_pylist())
    answer=[]
    cur=0
    for i,t in enumerate(tx):
        require(t['tx_key'] and t['first_span']==cur,'tx index')
        end=cur+t['span_count']
        require(end<=len(spans),'span bounds')
        values=[]
        for s in spans[cur:end]:
            j,o,n=s['batch_id'],s['offset'],s['length']
            require(s['tx_index']==i and j<len(rows) and n>0 and o+n<=len(rows[j]),'invalid span')
            batch=c.batches[j]
            for k in range(o,o+n):
                require((j,k) not in seen,'overlapping span')
                seen.add((j,k))
                row=rows[j][k]
                op,b,a=row['op'],row['before'],row['after']
                require({1:(False,True),2:(True,True),3:(True,False)}.get(op)==(b is not None,a is not None),'image validity')
                values.append((batch.database,batch.table,op,b,a))
        answer.append((t['tx_key'],values))
        cur=end
    require(cur==len(spans) and len(seen)==sum(map(len,rows)),'orphan data')
    return answer
