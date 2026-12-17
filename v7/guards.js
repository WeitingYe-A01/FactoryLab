const cycle=`create trigger noCycle before insert on relation when new.end is null begin
 select raise(abort,'cycle') where exists (
 with recursive ancestors(x) as (select new.parent union select r.parent from relation r join ancestors a on r.child=a.x where r.end is null)
 select 1 from ancestors where x=new.child);
 end;`
const claim="update part set state='reserved' where id=? and owner=? and version=? and qc='OK' and state='free' and frozen=0 and arrived=1"
const allocate='update stock set free=free-?,reserved=reserved+? where lot=? and free>=?'

module.exports={cycle,claim,allocate}
