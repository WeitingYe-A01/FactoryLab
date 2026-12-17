// Run after completed G normal profiles. Reads only the selected, audited lab runs.
const {fs}=require('./net'),assert=require('node:assert/strict')
const {DatabaseSync}=require('node:sqlite')
const round=x=>Math.round(x*1000)/1000
function summarize(run){
 assert.match(run,/^[a-f0-9-]{36}$/)
 const dir='data/'+run
 const s=JSON.parse(fs.readFileSync(dir+'/summary.json'))
 const a=s.audit
 assert.equal(s.state,'finished')
 assert.equal(s.ack,s.n)
 assert.equal(a.missing+a.duplicate,0)
 assert.equal(a.received,a.applied)
 assert.equal(a.history,a.applied)
 assert.equal(s.profile,'G')
 const d=new DatabaseSync(dir+'/hub.db',{readOnly:true})
 const latency=[],wait=[]
 for(const x of d.prepare("select finished,received,json_extract(h.body,'$.t') t from inbox join history h using(id)").iterate()){
 latency.push(x.finished-x.t)
 wait.push(x.finished-x.received)
 }
 d.close()
 assert.equal(latency.length,a.applied)
 const p=v=>{v.sort((a,b)=>a-b);return [50,95,99].map(n=>v[Math.ceil(v.length*n/100)-1])}
 const result={run,stride:s.stride||0,n:s.n,events:a.applied,load:s.load,ack:s.ack,missing:a.missing,duplicate:a.duplicate,
 productionMs:s.productionMs,syncMs:s.syncMs,peakBacklog:s.peakBacklog,peakPending:s.peakPending,eventToApply:p(latency),inboxToApply:p(wait),stages:s.edges[6].stages}
 if(!s.stride)return result
 const m=JSON.parse(fs.readFileSync(dir+'/meter.json'))
 const groups={},rows=[]
 let sqlCalls=0
 for(const [label,r] of Object.entries(m.records)){
 const phase=label.split(' ')[0],sql=label.slice(phase.length+1)
 if(!sql.startsWith('JSON.'))sqlCalls+=r.calls
 let group=phase
 if(sql==='COMMIT')group+=' commit'
 else if(sql.startsWith('JSON.'))group+=' JSON'
 else if(phase==='apply'){
 group+=' '+(/^savepoint|^release/.test(sql)?'savepoints':
 /^select v,last/.test(sql)?'version':
 /^insert into applied/.test(sql)?'proof':
 /^insert into progress/.test(sql)?'progress':
 /COMPLETED/.test(sql)?'complete':
 /^update dep|leftN=leftN/.test(sql)?'dependency':
 /^select .*where entity=/.test(sql)?'next':
 /^update inbox set status='READY' where id/.test(sql)?'wake':
 /^select \* from inbox where id/.test(sql)?'read':'other')
 }
 const g=groups[group]??={calls:0,ms:0}
 g.calls+=r.calls;g.ms+=r.estimatedMs
 rows.push({label,calls:r.calls,rows:r.rows,ms:round(r.estimatedMs),meanUs:round(r.meanUs),maxSampleMs:round(r.max),timed:r.timed})
 }
 for(const g of Object.values(groups))g.ms=round(g.ms)
 assert.equal(groups['apply proof'].calls,a.applied)
 const peak=k=>Math.max(...m.series.map(x=>x[k]))
 Object.assign(result,{sqlCalls,groups,writerCpuMs:m.cpuMs,httpCpuMs:m.httpCpuMs,verifyMs:m.verifyMs,elapsedMs:m.elapsed,
 peakRssMiB:round(peak('rss')/1048576),peakHeapMiB:round(peak('heap')/1048576),peakWalMiB:round(peak('wal')/1048576),
 peakReadyAgeMs:peak('readyAgeMs'),maxAppliedAgeMs:m.maxAge,commitMs:m.commitMs,checkpoint:m.checkpoint,checkpointMs:m.checkpointMs,
 rows:rows.sort((a,b)=>b.ms-a.ms),series:m.series,plans:m.plans})
 return result
}
const ids=process.argv.slice(2)
assert(ids.length)
const data=ids.map(summarize)
for(const x of data)console.log(x.run,x.stride,x.events,x.syncMs,x.eventToApply,x.sqlCalls)
fs.writeFileSync('results/profiles.json',JSON.stringify(data,null,2)+'\n')
