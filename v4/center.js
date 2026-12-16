const {db,tx,serve}=require('./common'),{pack}=require('./rules')
const [run,qty,mode]=process.argv.slice(2),d=db(run+'/central')
const digests=[null,...[1,2,3].map(i=>pack(d,2,i).digest)]
d.exec(`
CREATE TABLE IF NOT EXISTS current(sn INTEGER PRIMARY KEY,line INTEGER,actual INTEGER,rev INTEGER,eid TEXT UNIQUE,outcome TEXT);
CREATE TABLE IF NOT EXISTS history(line INTEGER,seq INTEGER,eid TEXT UNIQUE,sn INTEGER,oldRev INTEGER,before INTEGER,delta INTEGER,after INTEGER,outcome TEXT,stamp INTEGER,digest TEXT,PRIMARY KEY(line,seq),UNIQUE(sn,oldRev));
CREATE TABLE IF NOT EXISTS progress(line INTEGER PRIMARY KEY,seq INTEGER);
CREATE TABLE IF NOT EXISTS receipts(id INTEGER PRIMARY KEY,line INTEGER,firstSeq INTEGER,lastSeq INTEGER,added INTEGER,stamp INTEGER);`)
if(!d.prepare('select count(*) n from progress').get().n)tx(d,()=>{
 const add=d.prepare('insert into current values(?,?,?,0,NULL,NULL)')
 for(let i=1;i<=3;i++){
 d.prepare('insert into progress values(?,0)').run(i)
 for(let j=0;j<+qty;j++)add.run(i*1000000+j,i,12345000+(j%48+1)*100+(j*7919+i*1237)%40001-20000)
 }
})
const cursor=d.prepare('select seq from progress where line=?'),advance=d.prepare('update progress set seq=? where line=?')
const put=d.prepare('insert into history values(?,?,?,?,?,?,?,?,?,?,?)')
const prior=d.prepare('select * from history where line=? and seq=?')
const update=d.prepare('update current set actual=?,rev=rev+1,eid=?,outcome=? where line=? and sn=? and rev=? and actual=?')
const receipt=d.prepare('insert into receipts values(NULL,?,?,?,?,?)')
let total=d.prepare('select count(*) n from history').get().n,lag=0,batches=0,duplicates=0,dropped=0,server,online=false
const report=()=>process.send({total,lag,batches,duplicates,dropped,online})
function receive(path,b,reply,res){
 const {line,events}=b
 if(path!=='POST /sync'||b.run!==run||![1,2,3].includes(line)||!Array.isArray(events)||!events.length||events.length>500)return reply(400,{})
 let added=0
 try{
 tx(d,()=>{
 let seq=cursor.get(line).seq
 for(const [k,e] of events.entries()){
 if(!Number.isSafeInteger(e.seq)||e.seq!==events[0].seq+k||e.seq>seq+1||e.digest!==digests[line]||!['OK','NG'].includes(e.outcome)||e.before+e.delta!==e.after||!e.eid.startsWith(run+'-'))throw Error('invalid event')
 if(e.seq<=seq){
 const prev=prior.get(line,e.seq)
 if(!prev||Object.keys(prev).some(key=>key!=='line'&&prev[key]!==e[key]))throw Error('conflicting replay')
 continue
 }
 if(!update.run(e.after,e.eid,e.outcome,line,e.sn,e.oldRev,e.before).changes)throw Error('revision conflict')
 put.run(line,e.seq,e.eid,e.sn,e.oldRev,e.before,e.delta,e.after,e.outcome,e.stamp,e.digest)
 seq++;added++
 }
 advance.run(seq,line);receipt.run(line,events[0].seq,events.at(-1).seq,added,Date.now())
 })
 }catch(e){return reply(409,{reason:e.message})}
 if(added)lag=Math.max(lag,Date.now()-events[events.length-added].stamp)
 total+=added;duplicates+=events.length-added;batches++
 if(mode==='fault'&&!dropped&&line===1){dropped++;report();return res.destroy()}
 report()
 reply(200,{run,line,ack:events.at(-1).seq})
}
function listen(){
 server=serve(4,receive)
 server.on('listening',()=>{online=true;report()})
}
process.on('message',cmd=>{
 if(cmd==='off'&&online){server.close(()=>{online=false;report()});server.closeAllConnections()}
 if(cmd==='on'&&!online)listen()
})
process.on('disconnect',()=>process.exit())
listen()

