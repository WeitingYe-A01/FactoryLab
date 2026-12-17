// HTTP stays responsive while one worker owns the SQLite writer.
const {Worker}=require('node:worker_threads')
const {serve}=require('./net'),{run,key,mac}=require('./model'),{map,diskOK}=require('./sender')
const writer=new Worker(require.resolve('./hub.js'))
const cpu=require('./meter').cpu,base=cpu()
const pending=new Map()
let id=0,queued=0,verifyMs=0,rejected=0
function receive(path,b,reply,res){
 const start=performance.now(),p=b.packet
 if(path!=='POST /sync'||b.run!==run||!p||b.sig!==mac(key,'/sync',p))return reply(403,{})
 if(!Array.isArray(p.rows)||p.rows.length>256||p.epoch!==1||![1,2,3,4,5].includes(p.g)||
 !Number.isSafeInteger(p.high)||p.high<0||p.rows.some(x=>x.g!==p.g||x.seq>p.high||x.hash!==map(x.payload.event,x.seq).hash))return reply(400,{})
 if(queued+p.rows.length>8192||pending.size>=8192||!diskOK()){rejected++;return reply(429,{})}
 verifyMs+=performance.now()-start
 queued+=p.rows.length
 pending.set(++id,{at:Date.now(),reply,res,len:p.rows.length,sig:b.sig})
 writer.postMessage({id,p})
}
writer.on('message',m=>{
 if(m.ready)return serve(6,receive).on('listening',()=>process.send(m))
 if(m.measured){
 m.measured.httpCpuMs=cpu()-base
 m.measured.verifyMs=verifyMs
 require('node:fs').writeFileSync('data/'+run+'/meter.json',JSON.stringify(m.measured))
 return process.send({measured:true})
 }
 if(m.g)return process.send({...m,queued,verifyMs,rejected,oldestRequestMs:pending.size?Date.now()-pending.values().next().value.at:0})
 const x=pending.get(m.id)
 pending.delete(m.id);queued-=x.len
 if(m.drop)return x.res.destroy()
 x.reply(200,{ack:m.ack,sig:mac(key,x.sig,m.ack)})
})
writer.on('exit',()=>process.exit(1))
process.on('message',a=>writer.postMessage({action:a}))
process.on('disconnect',()=>process.exit())
