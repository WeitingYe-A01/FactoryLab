const {post,fs}=require('./common')
const seconds=+process.argv[2],run=crypto.randomUUID(),mode=process.argv[3],v=+process.argv[4]
const {pack,open,sample,judge}=require('./rules'),d=open()
const ref=[null,...[1,2,3].map(i=>{const p=pack(d,v,i);return {digest:p.digest,rules:JSON.parse(p.body).rules}})]
d.close()
let start,interval,reports,hits=0,okCount=0,ng=0,mismatch=0,reads={A:0,B:0,C:0}
let sent=0,ack=0,failed=0,skipped=0,flight=0,slots=0,stopped=false,done=false,lat=[],ledger=[],codes={}
function report(state){
 const sorted=lat.slice().sort((a,b)=>a-b)
 const pct=p=>+(sorted[Math.ceil(sorted.length*p)-1]||0).toFixed(2)
 const elapsed=(performance.now()-start)/1000
 const stats={run,v,mode,hits,reads,okCount,ng,mismatch,seconds,state,sent,ack,failed,skipped,flight,p95:pct(.95),p99:pct(.99),elapsed:+elapsed.toFixed(3),rps:Math.round(sent/Math.min(seconds,elapsed)),aps:Math.round(ack/elapsed),codes}
 if(state!=='running')fs.writeFileSync('data/'+run+'.json',JSON.stringify({stats,ledger}))
 process.send(stats)
}
async function send(k){
 const id=k%3+1,eid='L'+id+'-'+run+'-'+k,{reading,point}=sample(k),digest=ref[id].digest
 const t=performance.now();sent++;flight++
 const a=await post(id,'/event',{eid,reading,point,mode,v,digest})
 lat.push(performance.now()-t);flight--
 if(a.source===mode)reads[mode]++
 if(a.hit)hits++
 const expected=judge(ref[id].rules[point-1],reading)
 const match=a.decision===expected&&a.v===v&&a.digest===digest
 if(a.status===200&&!match)mismatch++
 if(a.status===200&&match){if(expected==='OK')okCount++;else ng++}
 const ok=match&&a.status===200&&a.eid===eid&&Number.isSafeInteger(a.sn)
 if(ok)ack++;else failed++
 const code=a.status||'network';codes[code]=(codes[code]||0)+1
 ledger.push([id,eid,reading,ok?a.sn:null,point,a.decision,expected,a.v,a.digest])
}
function tick(){
 const target=Math.min(seconds*4000,Math.floor((performance.now()-start)*4))
 if(!stopped){
 if(target-slots>720){skipped+=target-slots-720;slots=target-720}
 while(slots<target){if(flight>=1200)skipped++;else send(slots);slots++}
 }
 if((stopped||slots===seconds*4000)&&!flight&&!done){
 done=true;clearInterval(interval);clearInterval(reports);report(stopped?'stopped':'finished');process.disconnect()
 }
}
async function begin(){
 const warm=await Promise.all(Array.from({length:288},(_,k)=>{
 const id=k%3+1
 return post(id,'/event',{eid:'L'+id+'-warm-'+crypto.randomUUID(),...sample(k),v,mode,digest:ref[id].digest})
 }))
 if(warm.some(a=>a.status!==200)){process.send({state:'error',mode,v,reason:'warmup failed'},()=>process.exit(1));return}
 start=performance.now()
 interval=setInterval(tick,2);reports=setInterval(()=>report('running'),500)
}
begin()
process.on('message',()=>stopped=true)
process.on('disconnect',()=>process.exit())




