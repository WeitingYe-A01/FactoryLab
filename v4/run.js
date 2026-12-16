const {post,fs,db}=require('./common'),{fork,execFileSync}=require('node:child_process'),{once}=require('node:events'),assert=require('node:assert/strict')
const seconds=+process.argv[2],run=crypto.randomUUID(),dir='data/'+run,n=Math.ceil(seconds*4000/3)
assert(Number.isInteger(seconds)&&seconds>=1&&seconds<=60)
const mode=process.argv[3]||"normal",uploads={},samples=[]
let peak=0,offlineAt,onlineAt,downAck,offlineAck=0,caughtAt,downTotal
const sum=k=>Object.values(uploads).reduce((a,x)=>a+x[k],0)
const sleep=ms=>new Promise(r=>setTimeout(r,ms)),workers=[],lines={}
let center={total:0},stop=false
process.on('message',()=>stop=true)
process.on('disconnect',()=>process.exit())
function send(x){if(process.send)process.send(x);else if(x.state!=='running')console.log(x)}
function launch(name,args){
 const w=fork(name,args);workers.push(w)
 w.on('exit',()=>{if(!closing){console.error('worker exit',name);process.exit(1)}})
 return w
}
let closing=false
async function main(){
 fs.mkdirSync(dir)
 send({run,state:'preparing'})
 const source=db('business')
 for(let i=1;i<=3;i++)source.exec("vacuum into '"+dir+"/line"+i+".db'")
 source.exec("vacuum into '"+dir+"/central.db'");source.close()
 await Promise.all([1,2,3].map(async i=>{
 const w=launch('line.js',[run,i,n])
 w.on('message',m=>{if(m.id)lines[i]=m})
 await once(w,'message')
 }))
 const sync=launch('center.js',[run,n,mode])
 sync.on('message',m=>center=m)
 await once(sync,'message')
 async function upload(){
 await Promise.all([1,2,3].map(async i=>{
 const w=launch('upload.js',[run,i])
 w.on('message',m=>uploads[i]=m)
 await once(w,'message')
 }))
 }
 if(mode!=='deferred')await upload()
 let sent=0,flight=0,failed=0,skipped=0,slots=0,ng=0
 const lat=[],ledger=[],start=performance.now()
 async function request(k){
 const id=k%3+1,sn=id*1000000+Math.floor(k/3),eid=run+'-'+k,t=performance.now()
 sent++;flight++
 const a=await post(id,'/adjust',{sn,eid,rev:0})
 flight--;lat.push(performance.now()-t)
 if(a.status===200&&a.eid===eid&&a.sn===sn){ledger.push(a);if(a.outcome==='NG')ng++}else failed++
 }
 function stats(state){
 const elapsed=(performance.now()-start)/1000
 const sorted=lat.slice().sort((a,b)=>a-b)
 const pct=q=>+(sorted[Math.ceil(q*lat.length)-1]||0).toFixed(2)
 const pending=Math.max(0,ledger.length-sum('ack'))
 peak=Math.max(peak,pending)
 return {state,run,mode,uploads,pending,peak,retries:sum('retries'),bytes:sum('bytes'),offlineAt,onlineAt,offlineAck,caughtAt,seconds,sent,ack:ledger.length,failed,skipped,ng,flight,p95:pct(.95),p99:pct(.99),elapsed:+elapsed.toFixed(3),rps:Math.round(sent/Math.min(seconds,elapsed)),aps:Math.round(ledger.length/elapsed),center,lines}
 }
 const now=()=>Math.round(performance.now()-start)
 const timer=setInterval(()=>{
 const s=stats('running')
 samples.push([now(),s.ack,center.total,sum('ack'),s.pending,center.online])
 if(onlineAt&&!caughtAt&&s.pending<1000)caughtAt=now()
 send(s)
 },200)
 let off=false,on=false
 while(!stop&&slots<seconds*4000){
 if(mode==='fault'){
 if(!off&&now()>=seconds*200){off=true;sync.send('off')}
 if(off&&!center.online&&!offlineAt){offlineAt=now();downAck=ledger.length;downTotal=center.total}
 if(offlineAt&&!on&&now()>=seconds*650){on=true;offlineAck=ledger.length-downAck;assert.equal(center.total,downTotal);sync.send('on')}
 if(on&&center.online&&!onlineAt)onlineAt=now()
 }
 const target=Math.min(seconds*4000,Math.floor((performance.now()-start)*4))
 while(slots<target){if(flight>=1200)skipped++;else request(slots);slots++}
 await sleep(2)
 }
 while(flight)await sleep(3)
 clearInterval(timer)
 const s=stats('checking')
 send(s)
 fs.writeFileSync(dir+'/ledger.json',JSON.stringify({ledger,sent,ack:s.ack}))
 if(off&&!on)sync.send('on')
 if(mode==='deferred')await upload()
 for(let j=0;j<600&&(center.total<s.ack||sum('ack')<s.ack);j++){
 await sleep(50)
 if(j%4===0)send({...stats('draining'),elapsed:s.elapsed,aps:s.aps})
 }
 assert.equal(center.total,s.ack);assert.equal(sum('ack'),s.ack)
 if(mode==='fault'&&!stop){assert(offlineAck>0&&onlineAt&&center.dropped===1&&center.duplicates>0)}
 Object.assign(s,{pending:0,peak,bytes:sum('bytes'),retries:sum('retries'),uploads})
 fs.writeFileSync(dir+'/samples.json',JSON.stringify(samples))
 s.syncSeconds=+((performance.now()-start)/1000).toFixed(3)
 for(const id of [1,2,3]){
 const a=ledger.find(x=>Math.floor(x.sn/1000000)===id)
 if(!a)continue
 const b={sn:a.sn,eid:a.eid,rev:0}
 const [repeat,stale]=await Promise.all([post(id,'/adjust',b),post(id,'/adjust',{...b,eid:b.eid+'-stale'})])
 assert(repeat.replay&&repeat.after===a.after);assert.equal(stale.status,409)
 }
 await sleep(350)
 s.center=center;s.storage=fs.readdirSync(dir).filter(f=>f.includes(".db")).reduce((a,f)=>a+fs.statSync(dir+"/"+f).size,0);assert(s.ack>0||stop)
 s.audit=JSON.parse(execFileSync(process.execPath,['audit.js',run],{encoding:'utf8'}))
 s.example=ledger[0];s.state=stop?'stopped':'finished'
 fs.writeFileSync(dir+'/result.json',JSON.stringify(s,null,2))
 send(s)
}
main().catch(e=>{console.error(e);send({state:'error',run});process.exitCode=1}).finally(()=>{closing=true;for(const w of workers)w.kill();process.removeAllListeners("message");process.channel?.unref()})




