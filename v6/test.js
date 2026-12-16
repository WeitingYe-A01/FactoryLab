const {db,fs,tx,post,serve}=require('./common'),{id,raw,init,sign}=require('./model')
const {fork,spawn,execFileSync}=require('node:child_process'),assert=require('node:assert/strict'),{once}=require('node:events'),path=require('node:path')
const run=crypto.randomUUID(),dir='data/'+run,key=crypto.randomUUID(),qty=100
fs.mkdirSync(dir)
const ids=[1,2,3],children=new Set(),cores={},adapters={},devices={},logs=[]
const pause=ms=>new Promise(r=>setTimeout(r,ms))
function log(step){logs.push({step,at:Date.now()});console.log(step)}
const stores=[null,...ids.map(i=>{
 const d=db(run+'/gw'+i);init(d);d.exec('create table config(k text)')
 d.prepare('insert into config values(?)').run(key)
 return d
})]
const center=db(run+'/central')
center.exec('create table history(id integer primary key,body text);create table approvals(parent integer primary key,action text,expires integer,signature text)')
const add=center.prepare('insert or ignore into history values(?,?)')
function listen(){
 return serve(4,(path,b,reply)=>{
 if(path!=='POST /sync'||b.run!==run||sign(key,[run,b.gw,b.rows])!==b.mac)return reply(409,{})
 tx(center,()=>{for(const r of b.rows){
 assert.equal(Math.ceil(r.op/2),b.gw)
 const body=JSON.stringify(r)
 if(!add.run(r.id,body).changes)assert.equal(center.prepare('select body from history where id=?').get(r.id).body,body)
 }})
 reply(200,{mac:b.mac})
 })
}
const select=(gw,sql)=>stores[gw].prepare(sql).all()
const num=(gw,sql)=>select(gw,sql)[0].n
const job=(gw,n)=>stores[gw].prepare('select * from jobs where id=?').get(n)
let error,crash,server,ending=false
function track(w){
 children.add(w)
 w.on('exit',(code,sig)=>{if(children.delete(w)&&!ending)error=Error('unexpected exit '+w.pid+' '+code+' '+sig)})
 return w
}
async function kill(w){
 children.delete(w);const done=once(w,'exit');w.kill('SIGKILL');await done
}
async function bounded(p,ms=12000){
 let timer
 try{return await Promise.race([p,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('startup timeout')),ms)})])}finally{clearTimeout(timer)}
}
async function worker(i){
 const w=cores[i]=track(spawn('pwsh.exe',['-NoProfile','-NonInteractive','-File','worker.ps1',path.resolve(dir,'gw'+i+'.db'),String(i)],{windowsHide:true,stdio:['pipe','pipe','inherit']}))
 w.stdin.on('error',()=>{})
 await bounded(new Promise((resolve,reject)=>{
 w.stdout.on('data',chunk=>{if(chunk.toString().includes('READY'))resolve();else console.log(chunk.toString())})
 w.once('exit',()=>reject(Error('worker exited '+i)))
 }))
}
async function launch(kind,i){
 const w=track(fork('./'+kind+'.js',[run,i]))
 await bounded(once(w,'message'))
 if(kind==='adapter'){
 adapters[i]=w
 w.on('message',m=>{if(m.task&&cores[i]?.stdin.writable)cores[i].stdin.write(m.task+'\n')})
 }else devices[i]=w
}
function review(j,action,until=Date.now()+60000){
 const signature=sign(key,[run,j.id,action,until])
 return {parent:j.id,action,until,signature}
}
async function reject(gw,url,b,reason){
 const a=await post(gw,url,b)
 assert.equal(a.status,409);assert.equal(a.reason,reason)
}
async function scan(j){
 const r=await post(Math.ceil(j.op/2),'/scan',j)
 assert([200,409].includes(r.status))
}
function done(){return num(3,"select count(*) n from jobs where state in ('finished','scrap')")}
async function drive(target){
 const start=Date.now()
 while(done()<target){
 if(error)throw error
 if(Date.now()-start>30000)throw Error('flow timeout at '+done())
 if(crash){
 await crash
 assert.equal(job(2,24).state,'pending')
 log('B worker killed after rework device commit, before local result')
 await worker(2);crash=null
 }
 for(const gw of ids){
 const ready=select(gw,"select j.* from jobs j left join arrivals a on j.id=a.id where a.id is null and j.state='pending' order by j.sn limit 16")
 await Promise.all(ready.map(scan))
 }
 for(const j of select(3,"select * from jobs where state='hold' order by sn")){
 const action=j.round>=2?'scrap':j.sn%10===3?'retest':'rework'
 const req=review(j,action)
 if(j.sn===1&&j.round===0){
 await reject(3,'/review',{...req,signature:'bad'},'unauthorized')
 await reject(3,'/review',review(j,action,1),'expired')
 await reject(3,'/scan',{sn:1,id:16,op:6},'no-task')
 }
 if(j.round>=2)await reject(3,'/review',review(j,'rework'),'review-required')
 center.prepare('insert into approvals values(?,?,?,?)').run(j.id,action,req.until,req.signature)
 const times=j.sn===1&&j.round===0?100:1
 const replies=await Promise.all(Array.from({length:times},()=>post(3,'/review',req)))
 assert.equal(replies.filter(x=>x.approved).length,1)
 assert.equal(replies.filter(x=>x.replay).length,times-1)
 }
 await pause(10)
 }
}
async function main(){
 log(run)
 await Promise.all([1,2,3,4,5,6].map(i=>launch('device',i)))
 devices[4].on('message',m=>{if(m.fault===2)crash=kill(cores[2])})
 await Promise.all(ids.map(i=>launch('adapter',i)))
 tx(stores[1],()=>{
 const q=stores[1].prepare('insert into jobs(id,sn,round,op,input,parent) values(?,?,0,1,?,0)')
 for(let sn=1;sn<=qty;sn++)q.run(id(sn,0,1),sn,raw(sn))
 })
 const first=job(1,11)
 await reject(1,'/scan',{...first,op:2},'wrong-station')
 await reject(1,'/scan',{...first,sn:2},'wrong-piece')
 await reject(2,'/scan',{sn:1,id:13,op:3},'no-task')
 await Promise.all(select(1,'select * from jobs').map(scan))
 assert((await post(1,'/scan',first)).duplicate)
 await Promise.all(ids.map(worker))
 log('workers ready, central sync endpoint offline')
 await drive(qty)
 const stale=job(3,15)
 await reject(3,'/review',review(stale,'retest'),'conflict')
 const blocked=job(3,id(2,2,5))
 await reject(3,'/review',review(blocked,'rework'),'conflict')
 assert.equal(center.prepare('select count(*) n from history').get().n,0)
 assert.equal(num(1,"select n from metrics where name='full'")>0,true)
 await reject(3,'/scan',{sn:2,id:id(2,2,5),op:5},'already-processed')
 const x={run,sn:1,from:12,round:0,op:3,input:job(1,12).output,token:null}
 assert((await post(2,'/receive',{x,mac:sign(key,x)})).replay)
 const backlog=ids.reduce((s,g)=>s+num(g,'select count(*) n from outbox where sent=0'),0)
 log('offline sync backlog '+backlog)
 server=listen()
 for(let j=0;j<200&&ids.some(g=>num(g,"select count(*) n from outbox where sent=0")||num(g,"select count(*) n from jobs where state='sending'"));j++)await pause(50)
 if(error)throw error
 const report=JSON.parse(execFileSync(process.execPath,['audit.js',run],{encoding:'utf8'}))
 assert.equal(report.executions,backlog)
 console.log({...report,examples:undefined})
 fs.writeFileSync(dir+'/report.json',JSON.stringify({run,logs,report},null,2))
}
main().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>{ending=true;server?.close();for(const w of children)w.kill('SIGKILL')})
