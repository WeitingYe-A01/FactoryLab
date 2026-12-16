const {db,post}=require('./common')
const run=process.argv[2],line=+process.argv[3],d=db(run+'/line'+line)
d.exec('create table if not exists checkpoint(id integer primary key,seq integer);insert or ignore into checkpoint values(1,0)')
let ack=d.prepare('select seq from checkpoint').get().seq
const save=d.prepare('update checkpoint set seq=? where id=1')
const next=d.prepare('select * from changes where seq>? order by seq limit 500')
const head=d.prepare('select coalesce(max(seq),0) n from changes')
let attempts=0,retries=0,bytes=0,delay=100,peak=0
function report(){
 const pending=head.get().n-ack
 peak=Math.max(peak,pending)
 process.send({line,ack,attempts,retries,bytes,pending,peak})
}
async function tick(){
 const events=next.all(ack)
 if(!events.length)return setTimeout(tick,40)
 const body={run,line,events}
 attempts++;bytes+=Buffer.byteLength(JSON.stringify(body))
 const a=await post(4,'/sync',body)
 if(a.status===200&&a.run===run&&a.line===line&&a.ack===events.at(-1).seq){
 save.run(a.ack);ack=a.ack;delay=100;report()
 setTimeout(tick,events.length===500?80:120)
 }else{
 if(a.status===409)throw Error(a.reason)
 retries++;report();setTimeout(tick,delay);delay=Math.min(1000,delay*2)
 }
}
process.on('disconnect',()=>process.exit())
report();setInterval(report,200);tick()
