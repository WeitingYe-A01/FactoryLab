const {db,tx}=require('./common')
const [run,qty]=process.argv.slice(2),d=db(run+'/central')
const sources=[]
d.exec('create table if not exists current(sn INTEGER PRIMARY KEY,actual INTEGER,rev INTEGER,eid TEXT UNIQUE,outcome TEXT);create table if not exists progress(line INTEGER PRIMARY KEY,seq INTEGER)')
for(let i=1;i<=3;i++){
 const source=db(run+'/line'+i)
 if(!d.prepare('select seq from progress where line=?').get(i)){
 const insert=d.prepare('insert into current values(?,?,0,NULL,NULL)')
 tx(d,()=>{
 for(const x of source.prepare('select sn,actual from dimensions').iterate())insert.run(x.sn,x.actual)
 d.prepare('insert into progress values(?,0)').run(i)
 })
 }
 sources.push(source.prepare('select * from changes where seq>? order by seq limit 512'))
}
const cursor=d.prepare('select seq from progress where line=?')
const advance=d.prepare('update progress set seq=? where line=?')
const write=d.prepare('update current set actual=?,rev=rev+1,eid=?,outcome=? where sn=? and rev=? and actual=?')
let lag=0
function sync(){
 let total=0
 for(let j=0;j<3;j++){
 const seq=cursor.get(j+1).seq,rows=sources[j].all(seq)
 if(rows.length)tx(d,()=>{
 for(const r of rows){
 if(!write.run(r.after,r.eid,r.outcome,r.sn,r.oldRev,r.before).changes)throw Error('central version conflict')
 lag=Math.max(lag,Date.now()-r.stamp)
 }
 advance.run(rows.at(-1).seq,j+1)
 })
 if(rows.length)lag=Math.max(lag,Date.now()-rows[0].stamp);total+=seq+rows.length
 }
 process.send({total,lag})
}
sync();setInterval(sync,100)
process.on('disconnect',()=>process.exit())

