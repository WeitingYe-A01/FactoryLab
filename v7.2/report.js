const {fs}=require('./net'),{DatabaseSync}=require('node:sqlite')
const ids=process.argv.slice(2)
if(!ids.length)throw Error('supply run IDs')
function report(run){
 if(!/^[a-f0-9-]{36}$/.test(run))throw Error('invalid run')
 const dir='data/'+run
 const {profile,samples,downMs,upMs,peakPending,n,state,rate,mode,faults,sent,ack,errors,peakBacklog,feedMs,productionMs,syncMs,load,audit,edges}=JSON.parse(fs.readFileSync(dir+'/summary.json'))
 const d=new DatabaseSync(dir+'/hub.db',{readOnly:true})
 const latency=[],wait=[]
 for(const r of d.prepare("select finished,received,json_extract(h.body,'$.t') as t from inbox i join history h using(id)").iterate()){
 if(!r.finished||!r.t)throw Error('unfinished')
 latency.push(r.finished-r.t);wait.push(r.finished-r.received)
 }
 function quantiles(a){
 a.sort((x,y)=>x-y)
 return [50,95,99].map(p=>a[Math.ceil(p*a.length/100)-1])
 }
 const checkpoints=d.prepare('select * from checkpoint order by g').all()
 const issues=d.prepare('select count(*) n from issue').get().n
 const compacted=d.prepare("select count(*) n from inbox where body is null").get().n
 if(latency.length!==audit.applied||issues||checkpoints.length!==5||checkpoints.some(c=>c.done!==c.high||c.received!==c.high))throw Error('audit mismatch')
 d.close()
 return {run,profile,samples,downMs,upMs,peakPending,n,state,rate,mode,faults,sent,ack,errors,peakBacklog,feedMs,productionMs,syncMs,load,audit,checkpoints,issues,
 compacted,hub:edges[6],priority:[1,2,3,4,5].map(g=>edges[g].link.priority||0),replayed:[1,2,3,4,5].map(g=>edges[g].link.replayed),eventToAppliedMs:quantiles(latency),receiptToAppliedMs:quantiles(wait)}
}
const result=ids.map(report)
fs.mkdirSync('results',{recursive:true})
fs.writeFileSync('results/assembly.tmp',JSON.stringify(result,null,2))
fs.renameSync('results/assembly.tmp','results/assembly.json')
for(const r of result)console.log(r.profile,r.syncMs,r.compacted,r.n,r.audit.applied,r.audit.devices,r.issues,r.replayed,r.eventToAppliedMs,r.receiptToAppliedMs,r.checkpoints.map(x=>x.done))
