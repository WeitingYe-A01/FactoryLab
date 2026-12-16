const {post,fs,db}=require('./common'),{fork,execFileSync}=require('node:child_process'),{once}=require('node:events'),assert=require('node:assert/strict')
const seconds=+process.argv[2],run=crypto.randomUUID(),dir='data/'+run,n=Math.ceil(seconds*4000/3)
assert(Number.isInteger(seconds)&&seconds>=1&&seconds<=60)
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
 source.close()
 await Promise.all([1,2,3].map(async i=>{
 const w=launch('line.js',[run,i,n])
 w.on('message',m=>{if(m.id)lines[i]=m})
 await once(w,'message')
 }))
 const sync=launch('sync.js',[run,n])
 sync.on('message',m=>center=m)
 await once(sync,'message')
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
 return {state,run,seconds,sent,ack:ledger.length,failed,skipped,ng,flight,p95:pct(.95),p99:pct(.99),elapsed:+elapsed.toFixed(3),rps:Math.round(sent/Math.min(seconds,elapsed)),aps:Math.round(ledger.length/elapsed),center,lines}
 }
 const timer=setInterval(()=>send(stats('running')),500)
 while(!stop&&slots<seconds*4000){
 const target=Math.min(seconds*4000,Math.floor((performance.now()-start)*4))
 while(slots<target){if(flight>=1200)skipped++;else request(slots);slots++}
 await sleep(2)
 }
 while(flight)await sleep(3)
 clearInterval(timer)
 const s=stats('checking')
 send(s)
 fs.writeFileSync(dir+'/ledger.json',JSON.stringify({ledger,sent,ack:s.ack}))
 for(let j=0;j<100&&center.total<s.ack;j++)await sleep(100)
 s.syncSeconds=+((performance.now()-start)/1000).toFixed(3)
 for(const id of [1,2,3]){
 const a=ledger.find(x=>Math.floor(x.sn/1000000)===id)
 if(!a)continue
 const b={sn:a.sn,eid:a.eid,rev:0}
 const [repeat,stale]=await Promise.all([post(id,'/adjust',b),post(id,'/adjust',{...b,eid:b.eid+'-stale'})])
 assert(repeat.replay&&repeat.after===a.after);assert.equal(stale.status,409)
 }
 await sleep(350)
 s.center=center;assert(s.ack>0||stop)
 s.audit=JSON.parse(execFileSync(process.execPath,['audit.js',run],{encoding:'utf8'}))
 s.example=ledger[0];s.state=stop?'stopped':'finished'
 fs.writeFileSync(dir+'/result.json',JSON.stringify(s,null,2))
 send(s)
}
main().catch(e=>{console.error(e);send({state:'error',run});process.exitCode=1}).finally(()=>{closing=true;for(const w of workers)w.kill()})

