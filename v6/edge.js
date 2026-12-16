const {id,raw,init,sign}=require('./model')
const {db,tx,serve,post}=require('./network')
const [run,node,secret,qty]=process.argv.slice(2),g=+node,d=db(run+'/gw'+g)
init(d)
d.exec(`
CREATE INDEX pending_op ON jobs(state,op,id);
CREATE INDEX unsent ON outbox(sent,id);
CREATE TABLE parcel(task INTEGER PRIMARY KEY,sn INTEGER,op INTEGER,round INTEGER,parent INTEGER,early INTEGER);
CREATE TABLE moves(task INTEGER PRIMARY KEY,sn INTEGER,op INTEGER,round INTEGER,parent INTEGER,dispatched INTEGER DEFAULT 0);
CREATE INDEX waiting_moves ON moves(dispatched,task);
CREATE TABLE checks(task INTEGER PRIMARY KEY,source INTEGER,ready INTEGER,pass INTEGER,joined INTEGER,first TEXT);
CREATE INDEX unchecked ON checks(joined,ready);
CREATE TABLE authorizations(parent INTEGER PRIMARY KEY,action TEXT,who TEXT,reason TEXT,until INTEGER);
CREATE TABLE rejections(sn INTEGER,reason TEXT);
CREATE TABLE delay(task INTEGER PRIMARY KEY,due INTEGER);
CREATE TRIGGER move_after AFTER INSERT ON outbox WHEN new.op<5 BEGIN
 INSERT INTO moves(task,sn,op,round,parent) VALUES(new.id+1,new.sn,new.op+1,new.round,new.id);
 INSERT INTO delay VALUES(new.id,CAST((julianday('now')-2440587.5)*86400000 AS INTEGER)+CASE WHEN new.sn%2=1 THEN 190 ELSE 0 END);
END;
CREATE VIEW runnable AS SELECT j.id,j.sn,j.round,j.op,j.input,coalesce(r.dest,0) dest FROM jobs j JOIN arrivals a ON a.id=j.id AND a.sn=j.sn
 LEFT JOIN route r ON r.op=j.op AND r.result='DONE'
 WHERE j.state='pending' AND (j.op!=5 OR EXISTS(SELECT 1 FROM checks WHERE task=j.id)) AND
 (j.op!=6 OR EXISTS(SELECT 1 FROM checks c JOIN jobs p ON p.id=c.task WHERE c.task=j.parent AND c.joined=1 AND c.pass=1 AND p.result='OK'));
`)
const q=s=>d.prepare(s)
const task=q('select * from jobs where id=?'),insert=q('insert into jobs(id,sn,round,op,input,parent) values(?,?,?,?,?,?)')
const arrival=q('insert or ignore into arrivals values(?,?)')
const parcel=q('select * from parcel where task=?'),addParcel=q('insert into parcel values(?,?,?,?,?,?)')
const move=q('insert into moves(task,sn,op,round,parent) values(?,?,?,?,?)')
const cnt=q('insert into metrics values(?,1) on conflict(name) do update set n=n+1')
const wait=ms=>new Promise(r=>setTimeout(r,ms))
function add(k,sn,r,op,input,parent){
 insert.run(k,sn,r,op,input,parent)
 const p=parcel.get(k)
 if(p&&p.sn===sn&&p.parent===parent)arrival.run(k,sn)
}
const scan=(x)=>{
 const {sn,round,op,parent}=x,k=x.task
 if(!Number.isInteger(sn)||sn<1||sn>+qty||k!==id(sn,round,op)||Math.ceil(op/2)!==g)throw Error('wrong barcode')
 const old=parcel.get(k),j=task.get(k)
 if(old&&(old.sn!==sn||old.parent!==parent)||j&&(j.sn!==sn||j.parent!==parent))throw Error('bad handoff')
 if(!old)addParcel.run(k,sn,op,round,parent,+!j)
 if(j)arrival.run(k,sn)
}
function receive(x){
 const {sn,round,op,parent,input,token}=x,k=x.task
 if(k!==id(sn,round,op)||Math.ceil(op/2)!==g||round<0||round>2||!(
 op===3&&!round&&parent===id(sn,0,2)||op===5&&parent===id(sn,round,4)||
 op===4&&round>0&&parent===id(sn,round-1,5)&&token==='RW-'+parent))throw Error('route')
 const j=task.get(k)
 if(j){if(j.parent!==parent||j.input!==input)throw Error('conflicting task');return}
 if(op===4)q('insert into consumed values(?,?)').run(token,k)
 add(k,sn,round,op,input,parent)
}
function decide(a){
 const {parent,action,who,reason,until}=a,j=task.get(parent)
 const prev=q('select * from authorizations where parent=?').get(parent)
 if(prev){if(prev.action!==action)throw Error('conflict');return}
 if(!j||j.state!=='hold'||!['rework','retest','scrap'].includes(action)||j.round>=2&&action!=='scrap'||until<Date.now()||!who||!reason)throw Error('authorization')
 q('insert into authorizations values(?,?,?,?,?)').run(parent,action,who,reason,until)
 const token='RW-'+parent
 q('insert into decisions values(?,?,?)').run(parent,action,token)
 const dest=action==='rework'?4:action==='retest'?5:0,r=j.round+1,k=id(j.sn,r,dest)
 q('update jobs set state=?,dest=? where id=?').run(dest===4?'sending':dest===5?'retested':'scrap',dest,parent)
 if(dest)move.run(k,j.sn,dest,r,parent)
 if(dest===4)q('insert into delay values(?,?)').run(parent,Date.now()+80)
 if(dest===5){
 add(k,j.sn,r,5,j.output,parent)
 q('insert into consumed values(?,?)').run(token,k)
 q('insert into checks select ?,source,ready,pass,NULL,NULL from checks where task=?').run(k,parent)
 }
}
let feeds=[],timer
function flush(){
 timer=null;const items=feeds;feeds=[]
 try{
 tx(d,()=>{for(const x of items){
 const k=id(x.sn,0,1)
 x.replay=!!task.get(k)
 if(!x.replay){insert.run(k,x.sn,0,1,raw(x.sn),0);arrival.run(k,x.sn)}
 }})
 for(const x of items)x.reply(200,{sn:x.sn,replay:x.replay})
 }catch(e){console.error(e);for(const x of items)x.reply(503,{})}
}
const server=serve(g,(path,b,reply)=>{
 if(path==='POST /feed'&&g===1){
 if(b.run!==run||!Number.isInteger(b.sn)||b.sn<1||b.sn>+qty)return reply(400,{})
 if(feeds.length>=512)return reply(429,{})
 feeds.push({sn:b.sn,reply});if(!timer)timer=setTimeout(flush,6)
 return
 }
 if(b.run!==run||!Array.isArray(b.rows)||b.mac!==sign(secret,[run,path,b.rows]))return reply(403,{})
 const fn=path==='POST /scan'?scan:path==='POST /transfer'?receive:path==='POST /review'&&g===3?decide:null
 if(!fn)return reply(404,{})
 try{tx(d,()=>b.rows.forEach(fn));reply(200,{mac:b.mac})}
 catch(e){reply(409,{error:e.message})}
})
async function send(to,path,rows){
 const mac=sign(secret,[run,'POST '+path,rows])
 const a=await post(to,path,{run,rows,mac})
 if(a.status===409)throw Error(path+' '+a.error)
 return a.status===200&&a.mac===mac
}
const release=q("update jobs set state='released' where id=?")
const ack=q('update moves set dispatched=1 where task=?')
const sent=q('update outbox set sent=1 where id=?')
const awaiting=q("select j.* from jobs j join delay d on d.task=j.id where j.state='sending' and d.due<=? order by j.id limit 200")
const out=q('select * from outbox where sent=0 limit 300')
const motions=q('select * from moves where dispatched=0 limit 200')
async function delivery(){
 const items=motions.all()
 if(items.length&&await send(5,'/move',items))tx(d,()=>items.forEach(x=>ack.run(x.task)))
 const work=awaiting.all(Date.now())
 if(work.length){
 const rows=work.map(x=>{const r=x.round+(x.op===5?1:0);return {task:id(x.sn,r,x.dest),sn:x.sn,round:r,op:x.dest,parent:x.id,input:x.output,token:x.op===5?'RW-'+x.id:null}})
 if(await send(Math.ceil(rows[0].op/2),'/transfer',rows))tx(d,()=>work.forEach(j=>release.run(j.id)))
 }
 setTimeout(delivery,12)
}
const cases=q("select j.id,j.sn,j.round,j.output,c.pass from jobs j join checks c on c.task=j.id where j.state='hold' order by j.id limit 300")
async function sync(){
 if(g===3){
 const pending=cases.all()
 if(pending.length)await send(4,'/cases',pending)
 }
 const rows=out.all()
 if(rows.length){
 if(await send(4,'/sync',rows))tx(d,()=>rows.forEach(x=>sent.run(x.id)))
 else cnt.run('unsynced')
 }
 setTimeout(sync,45)
}
const spawnCheck=q(`select j.id,j.sn,j.round from jobs j join arrivals a on j.id=a.id where j.state='pending' and j.op=5 and not exists(select 1 from checks where task=j.id) limit 300`)
const start=q('insert into checks values(?,?,?,NULL,NULL,NULL)')
const candidates=q("select c.*,j.result,j.output,j.sn,j.round from checks c join jobs j on j.id=c.task where c.joined is null and (c.ready<=? or j.state='joining')")
const packageTask=q("update jobs set state=?,dest=? where id=?")
const finish=q('update checks set joined=1,first=?,pass=? where task=?')
const vision=q('update checks set pass=?,first=? where task=?')
const first=q('update checks set first=? where task=?')
function inspect(){
 const now=Date.now(),newChecks=spawnCheck.all(),list=candidates.all(now)
 if(newChecks.length||list.length)tx(d,()=>{
 for(const j of newChecks)start.run(j.id,j.id,now+(j.sn%2?100:0))
 for(const j of list){
 const who=j.first||(j.result?'dimension':'appearance'),pass=j.pass??+(j.sn%20!==0||j.round>0)
 if(j.ready>now){if(!j.first)first.run(who,j.task);continue}
 if(!j.result){if(j.pass===null)vision.run(pass,who,j.task);continue}
 const good=j.result==='OK'&&pass===1
 finish.run(who,pass,j.task)
 packageTask.run(good?'local':'hold',good?6:0,j.task)
 if(good){
 add(j.task+1,j.sn,j.round,6,j.output,j.task)
 move.run(j.task+1,j.sn,6,j.round,j.task)
 }
 }
 })
 setTimeout(inspect,12)
}
const totals=q("select count(*) n,sum(state='finished') packed,sum(state='scrap') scrap,sum(state='hold') held,sum(state='sending') sending,sum(state='pending') pending,sum(state='joining') joining from jobs")
server.on('listening',()=>{
 process.send({ready:true});delivery();sync();if(g===3)inspect()
 setInterval(()=>process.send({g,...totals.get(),backlog:q('select count(*) n from outbox where sent=0').get().n}),400)
})
process.on('disconnect',()=>process.exit())
