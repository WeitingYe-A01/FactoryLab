const {post,fs}=require('./net')
const {mac,run,key,owner,checksum}=require('./model')
const {envelope}=require('./inbox')
function map(x,seq){
 const {id,i,s}=x
 return envelope(id,s<=3?'kit-'+i+'-'+s:'motor-'+i,Math.max(1,s-3),
 s===4?[id-3,id-2,id-1]:[],{package:checksum,workOrder:'MO001',bom:12,route:7,ownership:s<4?1:s-2,event:x},
 owner[s],seq,s>=5?id-1:null)
}
class Limiter{
 constructor(){this.failures=0;this.rate=8000;this.tokens=256;this.last=0;this.state='CLOSED';this.until=0}
 fail(){
 const delay=Math.min(30000,100*2**Math.min(this.failures++,10))*(.5+Math.random()/2)
 this.until=Date.now()+Math.ceil(delay);this.state=this.failures>=3?'OPEN':'BACKOFF'
 this.tokens=1;this.rate=100;return delay
 }
 budget(){
 const now=Date.now()
 if(now<this.until)return 0
 if(this.failures){this.state='HALF-OPEN';return 1}
 this.tokens=Math.min(256,this.tokens+(now-this.last)*this.rate/1000)
 this.last=now;return Math.floor(this.tokens)
 }
 ok(cost,limit){
 this.state='CLOSED';this.failures=0;this.until=0
 const now=Date.now()
 // Refill during HTTP + ACK processing. Otherwise short polls lose almost all credit.
 const credit=process.env.PROFILE>='E'&&!this.failures?(now-this.last)*this.rate/1000:0
 this.tokens=Math.min(256,Math.max(0,this.tokens-cost)+credit);this.last=now
 this.rate=Math.min(limit,this.rate<500?500:this.rate*2)
 }
}
function diskOK(min=256*1024*1024){const x=fs.statfsSync('data');return x.bavail*x.bsize>min}
function sync(g,q,atomic){
 const control=new Limiter()
 const info={attempts:0,replayed:0,failures:0,high:0,received:0,done:0,gaps:[]}
 if(process.env.GROUP_ARM)info.ackMs=[]
 let heartbeat=0,requests=[],boundary=0
 const fair=process.env.PROFILE>='E'
 info.priority=0
 const recent=q('select e.body,o.seq from outbound o join event e on e.id=o.id where o.ack=0 and o.seq>? order by o.seq limit ?')
 const oldest=q('select e.body,o.seq from outbound o join event e on e.id=o.id where o.ack=0 order by o.seq limit ?')
 function select(limit){
 if(!fair||!boundary||limit<3)return oldest.all(limit)
 const newer=recent.all(boundary,Math.floor(limit*2/3))
 const old=oldest.all(limit-newer.length)
 if(!old.length||old[old.length-1].seq>boundary){boundary=0;return oldest.all(limit)}
 info.priority+=newer.length
 return old.concat(newer)
 }
 async function tick(){
 const limit=control.budget()
 if(!limit)return setTimeout(tick,Math.max(5,control.until-Date.now()))
 const rows=requests.length?q('select e.body,o.seq from outbound o join event e on e.id=o.id where seq=?').all(requests[0]):
 select(limit)
 const replay=requests.length>0
 if(!rows.length&&Date.now()<heartbeat)return setTimeout(tick,25)
 const high=q('select max(seq) n from outbound').get().n||0
 const packet={g,epoch:1,high,rows:rows.map(x=>map(JSON.parse(x.body),x.seq))}
 const sig=mac(key,'/sync',packet)
 info.attempts++
 const start=performance.now()
 const response=await post(6,'/sync',{run,packet,sig})
 const a=response.ack
 if(!a||response.status!==200||response.sig!==mac(key,sig,a)){
 info.failures++;if(fair&&!boundary)boundary=high
 return setTimeout(tick,Math.ceil(control.fail()))
 }
 if(a.rejected)throw Error('center quarantined message')
 if(rows.length&&info.ackMs)info.ackMs.push(Math.round((performance.now()-start)*100)/100)
 if(rows.length)atomic(()=>{
 for(const x of packet.rows){
 q('update outbound set ack=1 where seq=?').run(x.seq)
 q('update event set sent=1 where id=?').run(x.id)
 }
 })
 if(replay)info.replayed+=rows.length
 requests=a.gaps
 Object.assign(info,a)
 heartbeat=Date.now()+800;control.ok(rows.length,a.limit)
 setTimeout(tick,rows.length?2:50)
 }
 tick()
 return ()=>({...info,rate:control.rate,state:control.state,retryAt:control.until})
}
module.exports={map,sync,Limiter,diskOK}
