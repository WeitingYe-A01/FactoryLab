// Called inside the same transaction as progress, dependency release and proofs.
module.exports=function projectBatch(q,n,events,stringify=JSON.stringify,store=false){
 const history=[],inventory=[],relations=[],removed=[],terminal=[],dispatch=[]
 for(const x of events){
 if(!store)history.push([x.id,stringify(x)])
 if(x.s<=4)inventory.push(...x.parts)
 for(const [child,parent,pos,t,id] of x.links)relations.push([child,parent,pos,t,child,id])
 if(x.s===6)removed.push([x.i*100+3,x.t])
 if(x.s===7||x.s===5&&x.result==='OK'){
 terminal.push([x.i,x.t])
 if(n===100000)dispatch.push([x.i*100,(x.i-1)%1000<25?'shipped':(x.i-1)%1000<35?'warehouse':'wip'])
 }
 }
 // Power-of-two shapes bound the prepared statement cache.
 function insert(table,rows,pattern){
 for(let i=0;i<rows.length;){
 const size=2**Math.floor(Math.log2(Math.min(128,rows.length-i)))
 const values=pattern||'('+rows[i].map(()=>'?').join(',')+')'
 q('insert into '+table+' values '+Array(size).fill(values).join(',')).run(...rows.slice(i,i+size).flat())
 i+=size
 }
 }
 insert('history',history)
 insert('inventory',inventory)
 insert('replacement',removed)
 insert('relation',relations,'(?,?,?,?,(select stamp from replacement where child=?),?)')
 for(const [child,t] of removed)q('update relation set end=? where child=?').run(t,child)
 insert('terminal',terminal)
 insert('dispatch',dispatch)
}
