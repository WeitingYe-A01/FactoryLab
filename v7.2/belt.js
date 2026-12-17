const {db,serve,tx}=require('./net'),{run,n,conn,send,receive,target}=require('./model')
const d=db(run+'/belt'),q=conn(d)
d.exec(`create table orders(i integer primary key,sent default 0);
create index pending on orders(sent,i);
create table moves(id integer primary key,g,due,body,delivered default 0);
create index path on moves(g,delivered,due)`)
let queue=[],timer,delay=0,duplicate=false,wrong=false
function feed(){
 const list=queue;queue=[];timer=null
 tx(d,()=>list.forEach(({i})=>q('insert or ignore into orders(i) values(?)').run(i)))
 for(const {i,reply} of list)reply(200,{i})
}
async function orders(){
 const a=q('select i from orders where sent=0 order by i limit 300').all().map(x=>x.i)
 if(a.length&&(await Promise.all([1,2,3].map(g=>send(g,'/order',a)))).every(Boolean))tx(d,()=>a.forEach(i=>q('update orders set sent=1 where i=?').run(i)))
 setTimeout(orders,a.length===300?1:8)
}
async function belt(g){
 const rows=q('select id,body from moves where g=? and delivered=0 and due<=? limit 256').all(g,Date.now())
 const batch=rows.map(x=>JSON.parse(x.body))
 if(batch.length&&wrong){
 wrong=false
 const bad=structuredClone(batch[0]);bad.ids[0][0]=-1
 try{await send(g,'/scan',[bad]);throw Error('accepted invalid barcode')}
 catch(e){if(!e.message.includes('wrong label'))throw e;process.send({wrong:true})}
 }
 if(batch.length&&await send(g,'/scan',batch)){
 if(duplicate){duplicate=false;await send(g,'/scan',batch)}
 tx(d,()=>rows.forEach(x=>q('update moves set delivered=1 where id=?').run(x.id)))
 }
 setTimeout(()=>belt(g),batch.length===256?1:8)
}
serve(7,(path,b,reply)=>{
 if(path==='POST /feed'&&b.run===run&&Number.isInteger(b.i)&&b.i>0&&b.i<=n){
 if(queue.length>=1024)return reply(429,{})
 queue.push({i:b.i,reply});timer??=setTimeout(feed,5);return
 }
 if(!receive(path,b,reply))return
 if(path!=='POST /move')return reply(404,{})
 tx(d,()=>b.rows.forEach(x=>q('insert or ignore into moves(id,g,due,body) values(?,?,?,?)').run(x.i*10+x.s,target[x.s],Date.now()+(x.i%2?0:100)+delay,JSON.stringify(x))))
 reply(200,{sig:b.sig})
}).on('listening',()=>{process.send({ready:true});orders();belt(4);belt(5)})
process.on('message',m=>{if(m==='wrong')wrong=true;else if(m==='duplicate')duplicate=true;else delay=+m||0})
process.on('disconnect',()=>process.exit())
