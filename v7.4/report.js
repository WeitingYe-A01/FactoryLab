const {fs}=require('./net'),{DatabaseSync}=require('node:sqlite'),assert=require('node:assert/strict')
const pct=a=>{
 a.sort((a,b)=>a-b)
 return [50,95,99].map(p=>a[Math.ceil(p*a.length/100)-1])
}
function report(run){
 assert.match(run,/^[a-f0-9-]{36}$/)
 const dir='data/'+run
 const read=f=>JSON.parse(fs.readFileSync(dir+'/'+f+'.json'))
 const s=read('summary'),m=read('meter'),a=s.audit,cfg=require('./variant')(s.variant)
 assert.equal(s.state,'finished')
 assert.equal(s.ack,s.n)
 assert.equal(a.missing+a.duplicate,0)
 assert.equal(a.received,a.applied)
 assert.equal(a.history,a.applied)
 const d=new DatabaseSync(dir+'/hub.db',{readOnly:true})
 const sql=x=>d.prepare(x)
 const tables=sql('select name,pgsize,payload,unused,pageno pages from dbstat where aggregate=1 order by pgsize desc').all()
 const bytes=fs.statSync(dir+'/hub.db').size
 const indexBytes=sql("select sum(pgsize) n from dbstat where aggregate=1 and name in(select name from sqlite_schema where type='index')").get().n
 const rate=[],wait=[]
 let inputBytes=0
 for(const x of sql("select finished,received,json_extract(h.body,'$.t') t,length(cast(h.body as blob)) len from inbox i join history h using(id)").iterate()){
 rate.push(x.finished-x.t);wait.push(x.finished-x.received);inputBytes+=x.len
 }
 assert.equal(rate.length,a.applied)
 assert.equal(sql('select count(*) n from checkpoint where received=high and done=high').get().n,5)
 if(cfg.store)assert.equal(sql('select count(*) n from event_store').get().n,a.applied)
 if(!cfg.omit)assert.equal(sql('select count(body) n from inbox').get().n,0)
 d.close()
 const r={run,variant:s.variant,n:s.n,faults:s.faults,events:a.applied,history:a.history,devices:a.devices,
 feed:s.load,ack:s.ack,missing:a.missing,duplicate:a.duplicate,productionMs:s.productionMs,syncMs:s.syncMs,
 completionMs:Math.round(s.syncMs+m.tailMs+m.wal.finalMs),peakBacklog:s.peakBacklog,peakPending:s.peakPending,
 eventToApply:pct(rate),inboxToApply:pct(wait),syncAck:pct([1,2,3,4,5].flatMap(g=>s.edges[g].link.ackMs)),
 inputBytes,bytes,indexBytes,bytesPerMotor:Math.round(bytes/s.n),tables,
 lastProcessOnly:s.faults,ioBytes:s.ioBytes,walRatio:s.faults?null:+(m.wal.walBytes/inputBytes).toFixed(2),...m}
 console.log(r.variant,r.n,r.syncMs,r.completionMs,Math.round(r.bytes/1048576),Math.round(r.wal.walBytes/1048576),r.commitMs[1].toFixed(1),r.eventToApply[1],r.wal.fallback)
 return r
}
const ids=process.argv.slice(2)
assert(ids.length)
const data=ids.map(report)
fs.writeFileSync('results/assembly.json',JSON.stringify(data,null,2)+'\n')
