const {fork}=require('node:child_process'),{once}=require('node:events')
const {db,fs,post,tx}=require('./net'),redis=require('./redis'),{start,pause}=require('./cache'),{hash,schema,packSQL}=require('./model')
const n=+process.argv[2],mode=process.argv[3]||'C',faults=process.argv[4]==='fault',run=crypto.randomUUID(),dir='data/'+run
if(![100,10000,100000].includes(n)||!['A','B','C'].includes(mode))throw Error('invalid profile')
fs.mkdirSync(dir)
const rate=n===100000&&process.argv[6]==='paced'?1500:n===100?50:n===10000&&process.argv[6]!=='burst'?1000:4000
const profile=process.argv[5]||'G';if(!/^[A-G]$/.test(profile))throw Error('profile')
const env={...process.env,PROFILE:profile,RUN:run,KEY:crypto.randomUUID(),N:n,MODE:mode,INJECT:faults||process.argv[4]==="manual"?"1":"0",MANUAL:process.argv[4]==='manual'&&n===100?'1':'0'}
const stride=Number(process.argv[7]||0)
if(![0,1,16].includes(stride)||stride&&(profile!=="G"||faults))throw Error("meter requires G normal")
const arm=process.argv[8]||''
if(arm&&(!['row','base','wide','group','joint','all'].includes(arm)||stride||profile!=='G'||faults))throw Error('group experiment requires G normal')
env.GROUP_ARM=arm
env.METER=stride
const s={arm,stride,profile,run,n,mode,rate,faults,state:'starting',edges:{},online:false,cache:false,log:[],sent:0,ack:0,errors:0}
const workers=new Map(),floor={}
let failure,stopped=false,closing=false,body,timer,ts,changing=false
function publish(){if(process.connected)process.send(s)}
function log(x){s.log.push(x);console.log(x);publish()}
function check(){if(stopped)throw Error('stopped');if(failure)throw failure}
function track(g,w){
 workers.set(g,w)
 w.once('exit',code=>{
 if(workers.get(g)!==w||closing)return
 workers.delete(g)
 if(g===4&&code===77){log('D 设备完成后、事务提交前退出');launch(4).then(()=>log('D 重启，读取设备结果')).catch(e=>failure=e);return}
 failure=Error('worker '+g+' exit '+code)
 })
 return w
}
async function launch(g){
 if(workers.has(g))return
 if(g===9){
 track(9,await start())
 await redis('SET','v7:'+run,body)
 if(await redis('GET','v7:'+run)!==body)throw Error('cache')
 s.cache=true;return
 }
 const w=track(g,fork(g<=5?'edge.js':g===6?(profile==='A'?'baseline.js':'gateway.js'):g===7?'belt.js':g===8?'plant.js':'audit.js',[String(g)],{env:{...env,FLOOR:floor[g]||0},execArgv:[]}))
 w.on('message',m=>{if(m.seq)floor[g]=Math.max(floor[g]||0,m.seq);if(m.g)s.edges[g]=m;if(m.wrong)log('错件条码已拦截');if(m.result)s.audit=m.result})
 await Promise.race([once(w,'message'),once(w,'exit').then(()=>{throw Error('startup '+g)})])
 if(g===6)s.online=true
}
async function stop(g){
 const w=workers.get(g);if(!w)return
 workers.delete(g);const p=once(w,'exit');w.kill();await p
 if(g===9)s.cache=false
 if(g===6)s.online=false
}
async function action(a){
 if(changing||s.state!=='running')return
 changing=true
 try{
 if(a.action==='approve'&&env.MANUAL==='1')workers.get(4)?.send(a)
 if(['pauseHub','resumeHub','dropAck'].includes(a))workers.get(6)?.send(a)
 if(a==='offline'){await stop(6);await stop(9);log('中心及专用 Redis 已停止')}
 if(a==='online'){await launch(9);await launch(6);log('中心与缓存恢复')}
 if(a==='restart'){await stop(2);await launch(2);log('B 网关从本地生产包重启')}
 if(a==='ack')workers.get(4)?.send('drop')
 if(a==='duplicate')workers.get(7)?.send('duplicate')
 if(a==='wrong')workers.get(7)?.send('wrong')
 if(a==='device')workers.get(8)?.send('disconnect')
 if(['pause','resume','freeze','release','loss'].includes(a))workers.get(4)?.send(a)
 }finally{changing=false}
}
process.on('message',x=>{if(x==='stop')stopped=true;else action(x).catch(e=>failure=e)})
function cleanup(){closing=true;clearInterval(timer);for(const w of workers.values())w.kill()}
process.on('disconnect',()=>{cleanup();process.exit()})
process.on('SIGINT',()=>{cleanup();process.exit()})
async function main(){
 log(run)
 const hub=db(run+'/hub')
 tx(hub,()=>{schema(hub);body=JSON.stringify(hub.prepare(packSQL).all());env.PKG=hash(body);hub.prepare('insert into packages values(?,?)').run(env.PKG,body)})
 await launch(9)
 await Promise.all([1,2,3,4,5,6,7,...(n===100?[8]:[])].map(launch))
 if(env.INJECT==='1'){workers.get(6).send('dropAck');workers.get(7).send('wrong');workers.get(4).send('drop');workers.get(7).send('duplicate')}
 const elapsed=()=>Math.round(performance.now()-ts)
 s.manual=env.MANUAL==='1';s.state='running';ts=performance.now()
 let flight=0,peak=0
 const lat=[]
 async function feed(i){
 const t=performance.now();flight++;peak=Math.max(peak,flight)
 const a=await post(7,'/feed',{run,i})
 flight--;lat.push(performance.now()-t)
 if(a.status===200&&a.i===i)s.ack++;else s.errors++
 }
 const total=()=>Object.values(s.edges).filter(x=>x.g<6).reduce((a,x)=>a+x.sync,0)
 timer=setInterval(()=>{s.elapsed=elapsed();s.backlog=total();(s.samples??=[]).push([s.elapsed,s.backlog,s.edges[6]?.pending||0,s.edges[6]?.applied||0]);s.peakPending=Math.max(s.peakPending||0,s.edges[6]?.pending||0);s.peakBacklog=Math.max(s.peakBacklog||0,s.backlog);publish()},400)
 const gwsReady=()=>[1,2,3,4,5].every(g=>s.edges[g]?.link?.done===n+(g>=4?(n===100?1:n/250):0))
 let phase=0
 const expected=n
 let last=0
 while(true){
 check()
 if(s.sent<n){
 const due=Math.min(n,Math.floor(elapsed()*rate/1000))
 while(s.sent<due&&flight<768)feed(++s.sent)
 if(s.sent===n)s.feedMs=elapsed()
 }
 if(s.sent===n&&!flight&&!s.load){
 const end=elapsed();lat.sort((a,b)=>a-b)
 s.load={rps:Math.round(n*1000/s.feedMs),ackRate:Math.round(s.ack*1000/end),peak,p95:+lat[Math.ceil(n*.95)-1].toFixed(2),p99:+lat[Math.ceil(n*.99)-1].toFixed(2)}
 log(JSON.stringify(s.load))
 if(s.errors)throw Error('feed failed')
 }
 const done=(s.edges[5]?.done||0)-(s.edges[5]?.ng||0)
 if(faults&&!changing){
 if(!phase&&done>=.2*n){phase++;s.downMs=elapsed();s.downAt=done;await action('offline')}
 else if(phase===1&&done>=.6*n){phase++;s.restartAt=done;await action('restart')}
 else if(phase===2&&done>=.8*n){phase++;s.upAt=done;s.offlineBacklog=total();await action('online');s.upMs=elapsed()}
 }
 if(done===expected&&!s.productionMs)s.productionMs=elapsed()
 if(s.productionMs&&s.online&&s.cache&&s.edges[6]?.done===n&&s.edges[6]?.pending===0&&gwsReady()&&!total()&&Object.values(s.edges).every(x=>!x.shipping))break
 if(elapsed()-last>10000){last=elapsed();console.log(last,Object.values(s.edges).map(x=>x.done),total())}
 if(elapsed()>600000&&env.MANUAL!=='1')throw Error('timeout')
 await pause(s.sent<n?2:50)
 }
 s.backlog=total();s.syncMs=elapsed();s.state='auditing';clearInterval(timer);publish()
 if(stride||arm){
 const w=workers.get(6)
 await new Promise((resolve,reject)=>{
 const timeout=setTimeout(()=>reject(Error('meter timeout')),10000)
 w.on('message',m=>{if(m.measured){clearTimeout(timeout);resolve()}})
 w.send(arm?'finishGroup':'finishMeter')
 })
 }
 for(const g of [1,2,3,4,5,6,7,8])await stop(g)
 hub.close()
 const audit=fork('audit.js',[],{env,execArgv:['--max-old-space-size=3072']})
 workers.set(10,audit);audit.on('message',m=>{s.audit=m})
 if((await once(audit,'exit'))[0]||!s.audit)throw Error('audit failed')
 s.state='finished';s.online=s.cache=false;s.elapsed=s.syncMs
 fs.writeFileSync(dir+'/summary.json',JSON.stringify(s,null,2));publish();console.log(s.audit)
}
main().catch(e=>{console.error(e);s.state=stopped?'stopped':'error';s.error=e.message;publish();process.exitCode=1}).finally(()=>{cleanup();setTimeout(()=>process.exit(process.exitCode||0),200)})
