const {db,tx,serve,post}=require('./network'),{sign}=require('./model')
const [run,key]=process.argv.slice(2),d=db(run+'/belt')
d.exec('create table belt(task integer primary key,sn integer,op integer,round integer,parent integer,due integer,delivered integer default 0);create index moving on belt(delivered,due)')
const insert=d.prepare('insert or ignore into belt(task,sn,op,round,parent,due) values(?,?,?,?,?,?)')
const due=d.prepare('select * from belt where delivered=0 and due<=? order by due limit 600')
const ack=d.prepare('update belt set delivered=? where task=?')
let wrong=0
async function transport(){
 const batch=due.all(Date.now())
 await Promise.all([1,2,3].map(async g=>{
 const rows=batch.filter(x=>Math.ceil(x.op/2)===g)
 if(!rows.length)return
 async function scan(rows){
 const mac=sign(key,[run,'POST /scan',rows])
 const a=await post(g,'/scan',{run,rows,mac})
 return a
 }
 if(!wrong&&rows.some(x=>x.op===3)){
 const bad={...rows.find(x=>x.op===3),sn:0}
 const a=await scan([bad])
 if(a.status!==409)throw Error('wrong SN accepted')
 wrong++;d.exec('create table rejected as select 1 n')
 }
 const a=await scan(rows)
 if(a.status===200)tx(d,()=>rows.forEach(x=>ack.run(Date.now(),x.task)))
 else if(a.status===409)throw Error(a.error)
 }))
 setTimeout(transport,12)
}
serve(5,(path,b,reply)=>{
 if(path!=='POST /move'||b.run!==run||b.mac!==sign(key,[run,path,b.rows]))return reply(403,{})
 tx(d,()=>{for(const m of b.rows)insert.run(m.task,m.sn,m.op,m.round,m.parent,Date.now()+(m.sn%2?8:140))})
 reply(200,{mac:b.mac})
}).on('listening',()=>{process.send({ready:true});transport()})
process.on('disconnect',()=>process.exit())
