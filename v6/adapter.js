const {db,tx,serve,post}=require('./common'),{id,sign}=require('./model')
const [run,g]=process.argv.slice(2),gw=+g,d=db(run+'/gw'+g)
const key=d.prepare('select k from config').get().k
const job=d.prepare('select * from jobs where id=?')
const add=d.prepare('insert into jobs(id,sn,round,op,input,parent) values(?,?,?,?,?,?)')
const bump=name=>d.prepare('insert into metrics values(?,1) on conflict(name) do update set n=n+1').run(name)
function notify(task){process.send({task,gw})}
function ticket(j){
 const round=j.op===5?j.round+1:j.round
 const x={run,sn:j.sn,from:j.id,round,op:j.dest,input:j.output,token:j.op===5?'RW-'+j.id:null}
 return {x,mac:sign(key,x)}
}
const server=serve(gw,(path,b,reply,res)=>{
 const deny=reason=>{d.prepare('insert into refusals values(?)').run(reason);reply(409,{reason})}
 if(path==='POST /scan'){
 const j=job.get(b.id)
 if(!j)return deny('no-task')
 if(j.op!==b.op||Math.ceil(b.op/2)!==gw)return deny('wrong-station')
 if(j.sn!==b.sn)return deny('wrong-piece')
 if(j.state!=='pending')return deny('already-processed')
 const inserted=d.prepare('insert or ignore into arrivals values(?,?)').run(j.id,j.sn).changes
 if(inserted&&!(j.sn===7&&j.op%2===0))notify(j.id)
 return reply(200,{duplicate:!inserted})
 }
 if(path==='POST /review'&&gw===3){
 const j=job.get(b.parent)
 if(!j||j.op!==5||j.result!=='NG')return deny('not-ng')
 if(!['rework','retest','scrap'].includes(b.action)||sign(key,[run,b.parent,b.action,b.until])!==b.signature)return deny('unauthorized')
 if(!Number.isSafeInteger(b.until)||b.until<Date.now())return deny('expired')
 const prior=d.prepare('select action from decisions where parent=?').get(j.id)
 if(prior)return prior.action===b.action?reply(200,{replay:true}):deny('conflict')
 if(j.state!=='hold')return deny('not-held')
 if(j.round>=2&&b.action!=='scrap')return deny('review-required')
 const token='RW-'+j.id,task=id(j.sn,j.round+1,5)
 tx(d,()=>{
 d.prepare('insert into decisions values(?,?,?)').run(j.id,b.action,token)
 if(b.action==='retest'){
 add.run(task,j.sn,j.round+1,5,j.output,j.id)
 d.prepare('insert into consumed values(?,?)').run(token,task)
 }
 const state={rework:'sending',scrap:'scrap',retest:'retested'}[b.action]
 d.prepare('update jobs set state=?,dest=? where id=?').run(state,b.action==='rework'?4:0,j.id)
 })
 if(b.action==='retest')notify(task)
 return reply(200,{approved:true})
 }
 if(path==='POST /receive'){
 const {x,mac}=b
 if(!x||x.run!==run||mac!==sign(key,x))return deny('bad-proof')
 const {sn,round,op,input,from,token}=x
 const dest=id(sn,round,op)
 if(Math.ceil(op/2)!==gw||round<0||round>2||!(
 (op===3&&round===0&&from===id(sn,0,2)&&!token)||
 (op===5&&from===id(sn,round,4)&&!token)||
 (op===4&&round>0&&from===id(sn,round-1,5)&&token==='RW-'+from)
 ))return deny('bad-route')
 const prior=d.prepare('select mac from messages where id=?').get(dest)
 if(prior)return prior.mac===mac?reply(200,{mac,replay:true}):deny('conflict')
 if(job.get(dest))return deny('occupied')
 tx(d,()=>{
 d.prepare('insert into messages values(?,?)').run(dest,mac)
 if(token)d.prepare('insert into consumed values(?,?)').run(token,dest)
 add.run(dest,sn,round,op,input,from)
 })
 notify(dest)
 if(sn===4&&op===3){bump('lostAck');return res.destroy()}
 return reply(200,{mac})
 }
 reply(404,{})
})
async function transfer(){
 const batch=d.prepare("select * from jobs where state='sending' limit 16").all()
 await Promise.all(batch.map(async j=>{
 const body=ticket(j)
 const a=await post(Math.ceil(j.dest/2),'/receive',body)
 if(a.mac===body.mac&&a.status===200){
 d.prepare("update jobs set state='released' where id=?").run(j.id)
 if(a.replay)bump('ackRecovered')
 }else bump('handoffRetry')
 }))
 setTimeout(transfer,30)
}
async function sync(){
 const rows=d.prepare('select * from outbox where sent=0 order by id limit 40').all()
 if(rows.length){
 const mac=sign(key,[run,gw,rows])
 const a=await post(4,'/sync',{run,gw,rows,mac})
 if(a.status===200&&a.mac===mac)tx(d,()=>{const mark=d.prepare('update outbox set sent=1 where id=?');for(const r of rows)mark.run(r.id)})
 else bump('syncRetry')
 }
 setTimeout(sync,100)
}
server.on('listening',()=>{process.send({ready:true});transfer();sync()})
process.on('disconnect',()=>process.exit())
