const {db,tx,serve,post}=require('./common'),{hash}=require('./rules'),{sign,raw}=require('./shared'),bus=require('./modbus')
const run=process.argv[2],i=+process.argv[3],d=db(run+'/gw'+i)
const cfg=JSON.parse(d.prepare('select body from config').get().body)
const {key,digest,pkg,max}=cfg
if(hash(JSON.stringify(pkg))!==digest||pkg.v!==2||pkg.i!==i||cfg.run!==run)throw Error('local package invalid')
const rule=pkg.rules[0]
const job=d.prepare('select * from jobs where sn=?')
const add=d.prepare("insert into jobs values(?,?,?,'pending',null)")
const save=d.prepare("update jobs set state=?,body=? where sn=? and state='pending'")
const ready=d.prepare("select * from jobs where state='pending' order by sn limit 1")
const pending=d.prepare("select * from jobs where state='sending' order by sn limit 1")
const ack=d.prepare("update jobs set state='released' where sn=? and state='sending'")
const events=d.prepare('select * from outbox where sent=0 order by seq limit 20')
const mark=d.prepare('update outbox set sent=1 where seq<=?')
const append=d.prepare('insert into outbox(body,sent) values(?,0)')
const metric=d.prepare('insert into counters values(?,1) on conflict(name) do update set n=n+1')
const bump=name=>metric.run(name)
const server=serve(i,(path,b,reply,res)=>{
 if(path==='POST /feed'&&i===1&&Number.isInteger(b.to)){
 const next=d.prepare('select next from config').get().next
 if(b.to>max||b.to<next-1)return reply(409,{})
 tx(d,()=>{for(let sn=next;sn<=b.to;sn++)add.run(sn,raw(sn),'seed');d.prepare('update config set next=?').run(b.to+1)})
 return reply(200,{next:b.to+1})
 }
 if(path!=='POST /receive'||i===1)return reply(404,{})
 const e=b.event
 if(!e||e.run!==run||e.stage!==i-1||e.rev!==i-1||e.digest!==cfg.previous||!Number.isInteger(e.sn)||e.sn<1||e.sn>max||b.mac!==sign(e,key))return reply(409,{})
 const prev=job.get(e.sn)
 if(prev&&prev.proof!==b.mac)return reply(409,{})
 if(!prev)add.run(e.sn,e.after,b.mac)
 else bump('replayedTransfer')
 if(i===3&&e.sn===4&&!prev)return res.destroy()
 reply(200,{sn:e.sn,mac:b.mac})
})

async function work(){
 const j=ready.get()
 if(!j)return setTimeout(work,15)
 try{
 let result=await bus.read(i,j.sn)
 if(!result.sn){
 await bus.write(i,j.sn,j.before,rule.nominal)
 result=await bus.read(i,j.sn)
 }else bump('recoveredByRead')
 if(result.sn!==j.sn||result.stage!==i||result.before!==j.before)throw Error('mismatched device')
 const event={run,sn:j.sn,stage:i,rev:i,before:j.before,after:result.after,digest,proof:j.proof,
 outcome:i===3?(result.after>=rule.lowerLimit&&result.after<=rule.upperLimit?'OK':'NG'):'processed'}
 const body=JSON.stringify(event)
 tx(d,()=>{if(!save.run(i===3?'finished':'sending',body,j.sn).changes)throw Error('bad state');append.run(body)})
 }catch(e){bump(e.message==='timeout'?'timeout':'deviceError');return setTimeout(work,80)}
 setImmediate(work)
}
async function transfer(){
 const j=pending.get()
 if(!j)return setTimeout(transfer,20)
 const event=JSON.parse(j.body),mac=sign(event,key)
 const r=await post(i+1,'/receive',{event,mac})
 if(r.status===200&&r.sn===j.sn&&r.mac===mac){ack.run(j.sn);setImmediate(transfer)}
 else{bump('transferRetry');setTimeout(transfer,100)}
}
async function sync(){
 const rows=events.all()
 if(rows.length){
 const last=rows.at(-1).seq
 const a=await post(4,'/sync',{run,i,rows})
 if(a.status===200&&a.run===run&&a.i===i&&a.ack===last)mark.run(last)
 else bump('syncRetry')
 }
 setTimeout(sync,150)
}
server.on('listening',()=>{
 process.send({ready:true,digest})
 work();if(i<3)transfer();sync()
})
process.on('disconnect',()=>process.exit())

