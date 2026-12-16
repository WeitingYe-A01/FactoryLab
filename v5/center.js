const {db,tx,serve}=require('./common'),{pack}=require('./rules'),{raw,sign}=require('./shared')
const run=process.argv[2],d=db(run+'/central')
const c=d.prepare('select * from config').get(),digests=[null,...[1,2,3].map(i=>pack(d,2,i).digest)]
const get=d.prepare('select * from history where stage=? and seq=?')
const insert=d.prepare('insert into history values(?,?,?,?)')
const cursor=d.prepare('select last from progress where stage=?'),advance=d.prepare('update progress set last=? where stage=?')
const state=d.prepare('select * from current where sn=?')
const update=d.prepare('insert or replace into current values(?,?,?,?)')
const event=d.prepare('select body from history where sn=? and stage=?')
const server=serve(4,(path,b,reply)=>{
 const {rows,i}=b
 if(path!=='POST /sync'||b.run!==run||![1,2,3].includes(i)||!Array.isArray(rows)||!rows.length||rows.length>20)return reply(400,{})
 try{
 tx(d,()=>{
 let seq=cursor.get(i).last
 for(const r of rows){
 if(r.seq<=seq){if(get.get(i,r.seq)?.body!==r.body)throw Error('conflict');continue}
 const e=JSON.parse(r.body)
 if(r.seq!==++seq||e.stage!==i||e.run!==run||e.rev!==i||e.digest!==digests[i]||e.sn<1||e.sn>c.max)throw Error('invalid')
 insert.run(i,seq,e.sn,r.body)
 let cur=state.get(e.sn),rev=cur?.rev||0,actual=cur?.actual??raw(e.sn)
 while(rev<3){
 const h=event.get(e.sn,rev+1)
 if(!h)break
 const x=JSON.parse(h.body),proof=rev?sign(JSON.parse(event.get(e.sn,rev).body),c.secret):'seed'
 if(x.before!==actual||x.proof!==proof)throw Error('chain mismatch')
 actual=x.after;update.run(e.sn,++rev,actual,x.outcome)
 }
 }
 advance.run(seq,i)
 })
 reply(200,{run,i,ack:rows.at(-1).seq})
 }catch(e){reply(409,{})}
})
server.on('listening',()=>process.send({ready:true}))
process.on('disconnect',()=>process.exit())
