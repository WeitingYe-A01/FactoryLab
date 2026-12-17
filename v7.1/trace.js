const {conn,sn}=require('./model')
function tracer(d){
 const q=conn(d)
 const down=`with recursive tree(child,depth) as (
 select child,1 from relation where parent=?1 and start<=?2 and (end is null or end>?2)
 union all select r.child,t.depth+1 from tree t join relation r on r.parent=+t.child
 where r.start<=?2 and (r.end is null or r.end>?2) and t.depth<10)
 select child from tree order by child`
 function tree(i,time=Number.MAX_SAFE_INTEGER){return q(down).all({'1':i*100,'2':time}).map(x=>x.child)}
 function closure(i){return q('select child from closure where root=? order by child').all(i*100).map(x=>x.child)}
 function reverse(child){return q(`with recursive up(p) as (select parent from relation where child=? and end is null
 union select r.parent from relation r join up on r.child=up.p where r.end is null) select p from up order by p`).all(child).map(x=>x.p)}
 function detail(i){
 const current=tree(i)
 const history=q('select * from history where id between ? and ? order by id').all(i*10,i*10+9).map(r=>JSON.parse(r.body))
 return {motor:sn(i*100),current:current.map(sn),history,parts:q('select a.*,r.parent,r.pos,r.start,r.end from inventory a left join relation r on a.id=r.child where a.id between ? and ? order by id').all(i*100,i*100+99).map(x=>({...x,sn:sn(x.id)}))}
 }
 function recall(lot){
 return q(`select a.id,r.parent,r.end from inventory a join relation r on a.id=r.child where a.lot=? order by a.id`).all(lot)
 }
 return {tree,closure,reverse,detail,recall}
}
module.exports=tracer
