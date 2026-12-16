const {db}=require('./network'),{id,raw}=require('./model'),assert=require('node:assert/strict')
const [run,s,mode]=process.argv.slice(2),n=Number(s)
assert(/^[a-f0-9-]{36}$/.test(run))
const open=name=>{const d=db(run+'/'+name);assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok');return d}
const map=(d,table,k='id')=>new Map(d.prepare('select * from '+table).all().map(x=>[x[k],x]))
const hub=open('center'),history=map(hub,'history'),cases=map(hub,'cases','parent'),belt=open('belt'),travels=map(belt,'belt','task')
assert(belt.prepare('select n from rejected').get().n===1)
const jobs=new Map(),parcel=new Map(),consumed=new Map()
let checks,decisions
for(let g=1;g<=3;g++){
 const d=open('gw'+g),out=map(d,'outbox'),arr=map(d,'arrivals')
 for(const j of map(d,'jobs').values()){
 assert.equal(Math.ceil(j.op/2),g);assert(!jobs.has(j.id));jobs.set(j.id,j)
 assert.equal(arr.get(j.id).sn,j.sn)
 const e=out.get(j.id)
 assert.equal(e.sent,1)
 assert.deepEqual(JSON.parse(history.get(j.id).body),{...e,sent:0})
 for(const k of ['id','sn','op','round','input','output','result'])assert.equal(e[k],j[k])
 }
 for(const [k,v] of map(d,'parcel','task'))parcel.set(k,v)
 for(const [k,v] of map(d,'consumed','token')){assert(!consumed.has(k));consumed.set(k,v)}
 if(g===3){checks=map(d,'checks','task');decisions=map(d,'authorizations','parent')}
}
const dev=mode==='fast'?null:[null,...[1,2,3,4,5,6].map(i=>map(open('device'+i),'applied','sn'))]
const audit={pieces:n,executions:jobs.size,firstOK:0,packed:0,scrap:0,rework:0,retest:0,appearanceFirst:0,dimensionFirst:0,appearanceNG:0,physicalFirst:0,dataFirst:0,approvals:cases.size,duplicateExecutions:0,missing:0}
let count=0
for(let sn=1;sn<=n;sn++){
 let op=1,r=0,input=raw(sn),parent=0,visual=0
 while(true){
 const k=id(sn,r,op),j=jobs.get(k);assert(j,'missing '+k)
 assert.deepEqual([j.parent,j.input,j.round,j.op,j.sn],[parent,input,r,op,sn]);count++
 if(op!==1){
 const t=travels.get(k),p=parcel.get(k)
 assert(t&&p&&t.delivered>=t.due)
 assert.equal(t.parent,parent);assert.equal(p.parent,parent)
 if(p.early){assert([3,4,5].includes(op));audit.physicalFirst++}else audit.dataFirst++
 }
 const after=Math.max(12345000,input-[0,0,4000,8000,6000,0,0][op])
 assert.equal(j.output,after)
 if(dev){
 const rec=dev[op].get(Math.floor(k/10))
 assert.deepEqual([rec.before,rec.after,rec.attempts],[input,after,1])
 }
 input=after;parent=k
 if(op===6){assert.equal(j.state,'finished');audit.packed++;break}
 if(op!==5){
 if(op===4)visual=k+1
 assert.equal(j.state,op%2?'local':'released');op++;continue
 }
 const c=checks.get(k)
 assert.equal(c.joined,1);assert.equal(c.source,visual)
 assert.equal(c.pass,+(sn%20!==0||jobs.get(visual).round>0))
 if(!c.pass)audit.appearanceNG++
 if(c.first==='appearance')audit.appearanceFirst++;else audit.dimensionFirst++
 const ok=Math.abs(after-12345000)<=10000&&!(sn%10===3&&r===0)
 assert.equal(j.result,ok?'OK':'NG')
 if(ok&&c.pass){if(!r)audit.firstOK++;op++;continue}
 const a=cases.get(k),b=decisions.get(k)
 assert(a&&b&&a.sent===1&&a.who&&a.reason)
 for(const field of ['action','who','reason','until'])assert.equal(a[field],b[field])
 if(mode!=='manual')assert.equal(a.action,r>=2?'scrap':sn%10===3?'retest':'rework')
 if(a.action==='scrap'){assert.equal(j.state,'scrap');audit.scrap++;break}
 assert(++r<=2)
 if(a.action==='retest'){assert(c.pass);audit.retest++;op=5}else{audit.rework++;op=4}
 assert.equal(consumed.get('RW-'+k).id,id(sn,r,op))
 }
}
assert.equal(count,jobs.size);assert.equal(count,history.size)
assert.equal(count-n,travels.size);assert.equal(travels.size,parcel.size)
assert.equal(consumed.size,audit.rework+audit.retest)
assert.equal(cases.size,audit.scrap+consumed.size)
assert.equal(audit.packed+audit.scrap,n)
if(dev)assert.equal(dev.slice(1).reduce((s,m)=>s+m.size,0),count)
assert(audit.physicalFirst&&audit.dataFirst&&audit.appearanceFirst&&audit.dimensionFirst)
console.log(JSON.stringify(audit))
