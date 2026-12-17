'use strict'
const {fs}=require('./net'),{DatabaseSync}=require('node:sqlite')
const assert=require('node:assert/strict')
const pct=a=>{
 assert(a.length)
 a.sort((a,b)=>a-b)
 return [50,95,99].map(p=>a[Math.ceil(a.length*p/100)-1])
}
function report(run){
 assert.match(run,/^[a-f0-9-]{36}$/)
 const dir='data/'+run
 const s=JSON.parse(fs.readFileSync(dir+'/summary.json'))
 const m=JSON.parse(fs.readFileSync(dir+'/meter.json'))
 const a=s.audit
 assert.equal(s.state,'finished')
 assert.equal(s.profile,'G')
 assert.equal(s.arm,m.arm)
 assert.equal(s.ack,s.n)
 assert.equal(a.missing+a.duplicate,0)
 assert.equal(a.received,a.applied)
 assert.equal(a.history,a.applied)
 assert.equal(m.compacted+m.tail,a.applied)
 const samples=[1,2,3,4,5].flatMap(g=>s.edges[g].link.ackMs)
 assert.equal(samples.length,m.requests)
 const d=new DatabaseSync(dir+'/hub.db',{readOnly:true})
 const latency=[],wait=[]
 for(const x of d.prepare("select finished,received,json_extract(h.body,'$.t') t from inbox join history h using(id)").iterate()){
 latency.push(x.finished-x.t)
 wait.push(x.finished-x.received)
 }
 assert.equal(latency.length,a.applied)
 assert.equal(d.prepare('select count(*) n from inbox where body is not null').get().n,0)
 assert.equal(d.prepare('select count(*) n from checkpoint where received=high and done=high').get().n,5)
 d.close()
 const phases=Object.keys(m.commits).filter(k=>k!=='tail').map(k=>m.commits[k])
 const commits=phases.reduce((n,x)=>n+x.count,0)
 return {run,arm:s.arm,n:s.n,events:a.applied,feed:s.load,ack:s.ack,missing:a.missing,duplicate:a.duplicate,
 productionMs:s.productionMs,syncMs:s.syncMs,peakBacklog:s.peakBacklog,peakPending:s.peakPending,
 eventToApply:pct(latency),inboxToApply:pct(wait),syncAck:pct(samples),
 commits,commitMs:Math.round(phases.reduce((n,x)=>n+x.ms,0)),withTail:commits+m.commits.tail.count,
 completionMs:s.syncMs+Math.round(m.tailMs),...Object.fromEntries(Object.entries(m).filter(([key])=>key!=='commits')),breakdown:m.commits}
}
const ids=process.argv.slice(2)
assert(ids.length)
const data=ids.map(report)
for(const x of data)console.log(x.arm,x.n,x.commits,x.commitMs,x.syncMs,x.completionMs,x.peakBacklog,x.eventToApply[1],x.syncAck,x.multi,x.packets,x.joined,x.tail)
fs.writeFileSync('results/groups.json',JSON.stringify(data,null,2)+'\n')
