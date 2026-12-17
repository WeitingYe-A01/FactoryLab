const {conn}=require('./model'),{tx}=require('./net')
const bad='LOT-B20261201'
function seed(d,n){
 if(n!==100000)return
 tx(d,()=>{
 const add=d.prepare('insert or ignore into stock values(?,?,?)')
 for(let j=1;j<=600;j++)add.run(-j,bad,j<=500?'unused':'scrap')
 d.exec(`create table if not exists dispatch(motor integer primary key,state);
 insert or ignore into dispatch select i*100,case when (i-1)%1000<25 then 'shipped' when (i-1)%1000<35 then 'warehouse' else 'wip' end from terminal;`)
 })
}
function recall(d,lot,full){
 const q=conn(d)
 const rows=q(`select a.id,r.parent,r.end,${full?'m.state':"'current'"} as state from inventory a join relation r on r.child=a.id
 ${full?'left join dispatch m on m.motor=r.parent':''} where a.lot=? order by a.id`).all(lot)
 const totals={},samples=[]
 for(const x of rows){
 const category=x.end!==null?'removed':x.state
 totals[category]=(totals[category]||0)+1
 if(totals[category]<=3)samples.push({motor:x.parent/100,part:x.id,category})
 }
 for(const x of q('select state,count(*) n from stock where lot=? group by state').all(lot))totals[x.state]=x.n
 return {lot,totals,samples}
}
module.exports={seed,recall,bad}
