const {db,fs,post}=require('./network'),{raw,id}=require('./model')
const {fork,spawn,execFileSync}=require('node:child_process'),{once}=require('node:events'),path=require('node:path'),assert=require('node:assert/strict')
const mode=process.argv[2]||'auto',qty=mode==='fast'?(process.argv[3]==='100000'?100000:10000):mode==='manual'?10:40,run=crypto.randomUUID(),key=crypto.randomUUID(),dir='data/'+run
assert(['fast','auto','manual'].includes(mode));fs.mkdirSync(dir)
const wait=ms=>new Promise(r=>setTimeout(r,ms)),workers=new Set(),edges={},gws=[1,2,3]
const s={run,mode,qty,state:'starting',edges,online:false},send=()=>process.send?.(s)
let closing=false,quality,stopped=false,error
function track(w){
 workers.add(w)
 w.on('exit',code=>{if(workers.delete(w)&&!closing)error=Error('unexpected worker exit '+w.pid+' '+code)})
 return w
}
async function launch(script,args){
 const w=track(fork(script,args))
 const [m]=await Promise.race([once(w,'message'),once(w,'exit').then(()=>{throw Error(script+' exited before ready')})])
 if(!m.ready)throw Error('startup failed')
 return w
}
const cores={}
async function core(i){
 const w=track(spawn('pwsh.exe',['-NoProfile','-NonInteractive','-File','live.ps1',path.resolve(dir,'gw'+i+'.db'),String(i),mode],{windowsHide:true,stdio:['ignore','pipe','inherit']}))
 cores[i]=w
 await new Promise((resolve,reject)=>{
 w.stdout.on('data',c=>{if(c.toString().includes('READY'))resolve()})
 w.once('exit',()=>reject(Error('C# startup')))
 })
}
async function online(){
 quality=await launch('quality.js',[run,key,mode]);s.online=true
}
const check=()=>{if(error)throw error;if(stopped)throw Error('stopped')}
async function main(){
 console.log(run,mode);send()
 if(mode!=='fast')await Promise.all([1,2,3,4,5,6].map(i=>launch('device.js',[run,i])))
 await launch('belt.js',[run,key])
 await Promise.all(gws.map(async i=>{
 const w=await launch('edge.js',[run,i,key,qty])
 w.on('message',m=>{edges[i]=m;s.high??={};s.high[i]=Math.max(s.high[i]||0,m.pending)})
 await core(i)
 }))
 await online()
 if(mode==='auto'){
 const exited=once(quality,'exit');workers.delete(quality);quality.kill('SIGKILL');await exited
 s.online=false
 assert.equal((await post(4,'/manual',{run})).status,undefined)
 }
 const start=performance.now(),elapsed=()=>Math.round(performance.now()-start)
 s.state='running';send()
 let flight=0,ack=0,failed=0,attempts=0,peak=0
 const lat=[],retry=[]
 async function feed(sn){
 const t=performance.now()
 attempts++;flight++;peak=Math.max(peak,flight)
 const a=await post(1,'/feed',{run,sn})
 lat.push(performance.now()-t);flight--
 if(a.status===200&&a.sn===sn)ack++
 else{failed++;retry.push(sn)}
 }
 const timer=setInterval(()=>{s.elapsed=elapsed();s.ack=ack;s.sent=attempts;send()},400);timer.unref()
 const target=mode==='fast'?4000:25
 let issued=0
 while(issued<qty){
 check()
 const due=Math.min(qty,Math.floor(elapsed()*target/1000))
 while(issued<due&&flight<768)feed(++issued)
 if(issued<qty)await wait(2)
 }
 const sentMs=elapsed()
 while(flight)await wait(3)
 const ackMs=elapsed()
 lat.sort((a,b)=>a-b)
 s.load={target,sentMs,ackMs,issued,ack,failed,peak,rps:Math.round(issued*1000/sentMs),ackRate:Math.round(ack*1000/ackMs),p95:+lat[Math.ceil(.95*qty)-1].toFixed(2),p99:+lat[Math.ceil(.99*qty)-1].toFixed(2)}
 console.log(s.load)
 if(retry.length){const pending=retry.splice(0);for(const sn of pending)await feed(sn)}
 assert.equal(ack,qty)
 const c=db(run+'/gw3'),hub=db(run+'/center')
 const total=sql=>c.prepare(sql).get().n
 const terminals=()=>total("select count(*) n from jobs where state in ('finished','scrap')")
 let last=0
 for(;;){
 check()
 const n=terminals(),held=total("select count(*) n from jobs where state='hold'")
 if(!s.online&&n+held===qty){
 const offline={packed:n,held,approvals:hub.prepare('select count(*) n from cases').get().n}
 assert.equal(n,26);assert.equal(held,14);assert.equal(offline.approvals,0)
 await wait(500)
 assert.equal(terminals(),n)
 s.offline=offline;console.log({offline})
 // Hold the processing worker down while the adapter durably consumes the authorization.
 const worker=cores[2],done=once(worker,'exit')
 workers.delete(worker);worker.kill('SIGKILL');await done
 await online()
 const local=db(run+'/gw2'),device=db(run+'/device4')
 const pending=local.prepare("select j.id from consumed c join jobs j on j.id=c.id join arrivals a on a.id=j.id where j.state='pending' and j.op=4")
 let job
 for(let i=0;i<100&&!job;i++){check();await wait(50);job=pending.get()}
 assert(job)
 assert(!device.prepare('select 1 from applied where sn=?').get(Math.floor(job.id/10)))
 s.beforeAction={pendingId:job.id,applied:0}
 local.close();device.close()
 await core(2)
 }
 if(n===qty)break
 if(elapsed()-last>5000){console.log(elapsed(),n,held,edges);last=elapsed()}
 if(elapsed()>180000&&mode!=='manual')throw Error('production timeout')
 await wait(80)
 }
 s.productionMs=elapsed();s.state='syncing'
 const links=gws.map(i=>db(run+'/gw'+i))
 const belt=db(run+'/belt')
 for(let j=0;j<400;j++){
 check()
 if(links.every(d=>!d.prepare("select 1 from jobs where state='sending' union all select 1 from outbox where sent=0 union all select 1 from moves where dispatched=0 limit 1").get())&&!belt.prepare('select 1 from belt where delivered=0 limit 1').get()&&!hub.prepare('select 1 from cases where sent=0 limit 1').get())break
 await wait(50)
 }
 s.syncMs=elapsed()
 clearInterval(timer)
 for(const i of gws){
 const d=links[i-1]
 edges[i]={g:i,...d.prepare("select count(*) n,sum(state='finished') packed,sum(state='scrap') scrap,sum(state='hold') held,sum(state='sending') sending,sum(state='pending') pending,sum(state='joining') joining from jobs").get(),backlog:d.prepare('select count(*) n from outbox where sent=0').get().n}
 }
 s.state='auditing';send()
 const audit=execFileSync(process.execPath,['--max-old-space-size=4096','verify-live.js',run,qty,mode],{encoding:'utf8'})
 s.audit=JSON.parse(audit)
 s.state='finished';s.ack=ack;s.sent=attempts;s.elapsed=s.syncMs
 console.log(s.audit);fs.writeFileSync(dir+'/summary.json',JSON.stringify(s,null,2));send()
}
function cleanup(){closing=true;for(const w of workers)w.kill('SIGKILL')}
process.on('message',()=>{stopped=true})
process.on('disconnect',()=>{cleanup();process.exit()})
main().catch(e=>{console.error(e);s.state=stopped?'stopped':'error';send();process.exitCode=1}).finally(()=>{cleanup();process.channel?.unref()})
