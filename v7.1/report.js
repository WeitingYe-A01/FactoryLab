const {fs}=require('./net'),{DatabaseSync}=require('node:sqlite')
const ids=process.argv.slice(2)
if(!ids.length)throw Error('supply run IDs')
function report(run){
 if(!/^[a-f0-9-]{36}$/.test(run))throw Error('invalid run')
 const dir='data/'+run
 const {n,state,rate,mode,faults,sent,ack,errors,peakBacklog,feedMs,productionMs,syncMs,load,audit,edges}=JSON.parse(fs.readFileSync(dir+'/summary.json'))
 const d=new DatabaseSync(dir+'/hub.db',{readOnly:true})
 const latency=[],wait=[]
 for(const r of d.prepare("select finished,received,json_extract(body,'$.event.t') as t from inbox").iterate()){
 if(!r.finished||!r.t)throw Error('unfinished')
 latency.push(r.finished-r.t);wait.push(r.finished-r.received)
 }
 function quantiles(a){
 a.sort((x,y)=>x-y)
 return [50,95,99].map(p=>a[Math.ceil(p*a.length/100)-1])
 }
 const checkpoints=d.prepare('select * from checkpoint order by g').all()
 const issues=d.prepare('select count(*) n from issue').get().n
 d.close()
 return {run,n,state,rate,mode,faults,sent,ack,errors,peakBacklog,feedMs,productionMs,syncMs,load,audit,checkpoints,issues,
 replayed:[1,2,3,4,5].map(g=>edges[g].link.replayed),eventToAppliedMs:quantiles(latency),receiptToAppliedMs:quantiles(wait)}
}
const result=ids.map(report)
fs.mkdirSync('results',{recursive:true})
fs.writeFileSync('results/assembly.json',JSON.stringify(result,null,2))
for(const r of result)console.log(r.n,r.audit.applied,r.audit.devices,r.issues,r.replayed,r.eventToAppliedMs,r.receiptToAppliedMs,r.checkpoints.map(x=>x.done))
