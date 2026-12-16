const {db,tx,post,fs}=require('./common'),{pack}=require('./rules'),assert=require('node:assert/strict')
const {fork,execFileSync}=require('node:child_process'),{once}=require('node:events')
const run=crypto.randomUUID(),dir='data/'+run,max=60,key=crypto.randomUUID()
fs.mkdirSync(dir)
const source=db('business')
source.exec("vacuum into '"+dir+"/central.db'")
source.close()
const center=db(run+'/central')
center.exec(`create table config(max integer,secret text);
create table current(sn integer primary key,rev integer,actual integer,outcome text);
create table progress(stage integer primary key,last integer);
create table history(stage integer,seq integer,sn integer,body text,primary key(stage,seq),unique(sn,stage));`)
center.prepare('insert into config values(?,?)').run(max,key)
for(let i=1;i<=3;i++){
 center.prepare('insert into progress values(?,0)').run(i)
 const d=db(run+'/gw'+i),p=pack(center,2,i)
 d.exec(`create table config(body text,next integer);
 create table jobs(sn integer primary key,before integer,proof text,state text,body text);
 create table outbox(seq integer primary key,body text unique,sent integer);
 create table counters(name text primary key,n integer)`)
 d.prepare('insert into config values(?,1)').run(JSON.stringify({run,key,max,pkg:JSON.parse(p.body),digest:p.digest,previous:i>1?pack(center,2,i-1).digest:null}))
 d.close()
}
center.close()
const workers={},timeline=[],start=Date.now(),ids=[1,2,3]
const log=(name,data)=>{const m={ms:Date.now()-start,name,data};console.log(m);timeline.push(m)}
const sleep=ms=>new Promise(r=>setTimeout(r,ms))
async function until(test){
 const deadline=Date.now()+12000
 while(!test()){if(Date.now()>deadline)throw Error('timeout '+test);await sleep(25)}
}
async function launch(name,i=0){
 const w=workers[name+i]=fork(name+'.js',[run,i])
 const m=await new Promise((ok,fail)=>{
 const timer=setTimeout(()=>fail(Error('startup timeout')),5000)
 w.once('message',x=>{clearTimeout(timer);ok(x)})
 w.once('exit',()=>{clearTimeout(timer);fail(Error(name+i+' exited'))})
 })
 assert(m.ready)
 return w
}
async function kill(name,i=0){
 const w=workers[name+i]
 const done=once(w,'exit')
 w.kill('SIGKILL');await done;delete workers[name+i]
}
function read(name,sql){
 const d=new (require('node:sqlite').DatabaseSync)(dir+'/'+name+'.db',{readOnly:true})
 try{return d.prepare(sql).get()?.n}finally{d.close()}
}
const count=(i,where)=>read('gw'+i,'select count(*) n from jobs where '+where)
const sent=()=>ids.reduce((s,i)=>s+read('gw'+i,'select count(*) n from outbox where sent=1'),0)
const offline=async()=>assert.equal((await post(4,'/sync',{})).status,undefined)
async function feed(to){assert.equal((await post(1,'/feed',{to})).status,200)}
async function main(){
 log('run',run)
 await launch('center')
 const devices=await Promise.all(ids.map(i=>launch('device',i)))
 let crash
 devices[1].on('message',m=>{if(m.fault===12)crash=kill('gateway',2)})
 await Promise.all(ids.map(i=>launch('gateway',i)))
 await feed(5);await until(()=>sent()===15)
 log('online completed',5)
 await kill('center');await offline()
 await feed(12)
 await until(()=>!!crash);await crash
 await Promise.all([kill('gateway',1),kill('gateway',3)])
 await Promise.all(ids.map(i=>kill('device',i)))
 assert.equal(count(2,"sn=12 and state='pending'"),1)
 assert.equal(read('device2','select count(*) n from applied where sn=12'),1)
 log('all stopped, device applied but gateway pending',12)
 await offline()
 const local=db(run+'/gw3'),body=local.prepare('select body from config').get().body
 const bad=JSON.parse(body);bad.pkg.rules[0].nominal++
 const set=local.prepare('update config set body=?')
 set.run(JSON.stringify(bad))
 try{
 assert.throws(()=>execFileSync(process.execPath,['gateway.js',run,'3'],{stdio:'pipe',timeout:2000}),e=>e.stderr.toString().includes('local package invalid'))
 }finally{set.run(body);local.close()}
 log('corrupt package rejected',3)
 await launch('gateway',1)
 await feed(25)
 await until(()=>read('gw1',"select n from counters where name='deviceError'")>0)
 assert.equal(count(1,"sn>12 and state='pending'"),13)
 log('isolated gateway boot, queued without device',13)
 await Promise.all(ids.map(i=>launch('device',i)))
 await launch('gateway',2)
 await until(()=>count(2,"state='sending'")>=14)
 assert.equal(count(3,'sn>=12'),0)
 log('peer C unavailable, B waiting',count(2,"state='sending'"))
 await launch('gateway',3)
 const fake={run,sn:1,rev:2,stage:2,digest:bad.previous}
 assert.equal((await post(3,'/receive',{event:fake,mac:'bad'})).status,409)
 await until(()=>count(3,"state='finished'")===25)
 await feed(max)
 await until(()=>count(3,"state='finished'")===max&&count(2,"state='released'")===max&&count(1,"state='released'")===max)
 await offline()
 assert.equal(sent(),15)
 assert.equal(read('central','select count(*) n from history'),15)
 assert.equal((await post(1,'/feed',{to:max+1})).status,409)
 assert.equal((await post(3,'/receive',{event:{run,sn:1,rev:1,stage:1},mac:'bad'})).status,409)
 const bus=require('./modbus')
 const r=await bus.read(2,12)
 await assert.rejects(bus.write(2,12,r.before+1,12345100),/exception 3/)
 log('exhausted range, wrong stage, wrong proof and conflicting device command rejected',4)
 log('offline full route complete',{total:max,backlog:3*max-sent()})
 await launch('center')
 await until(()=>sent()===max*3)
 log('center recovered',sent())
 const audit=JSON.parse(execFileSync(process.execPath,['audit.js',run],{encoding:'utf8'}))
 console.log(audit)
 fs.writeFileSync(dir+'/report.json',JSON.stringify({run,timeline,audit},null,2))
}
main().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>{for(const w of Object.values(workers))w.kill('SIGKILL')})
