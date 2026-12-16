const {createHash}=require('node:crypto')
const {DatabaseSync}=require('node:sqlite')
const hash=x=>createHash('sha256').update(x).digest('hex')
const open=()=>new DatabaseSync('data/business.db',{readOnly:true})
const key=(v,i,h)=>'factorylab:pkg:'+v+':L'+i+':'+h
function sample(k){
 let n=Math.imul(k+731,0x9e3779b1)>>>0
 n=Math.imul(n^(n>>>16),0x45d9f3b)>>>0
 const point=1+Math.floor(k/3)%48
 return {point,reading:((12345000+point*100+n%20001-10000)/1e6).toFixed(6)}
}
function judge(r,reading){
 if(!r||![r.lowerLimit,r.upperLimit,r.bias].every(Number.isSafeInteger)||r.lowerLimit>=r.upperLimit)throw Error('invalid')
 const measured=Number(reading.replace('.',''))-r.bias
 return measured>=r.lowerLimit&&measured<=r.upperLimit?'OK':'NG'
}
function pack(d,v,i){
 const p=d.prepare("select * from releases where version=? and line=? and state='published'").get(v,i)
 if(!p||hash(p.body)!==p.digest)throw Error('release')
 return p
}
const sql=`
WITH candidates AS (
SELECT m.seq point,m.label,m.method,m.precisionDigits,u.symbol,u.scale,
 w.code workOrder,w.lot,w.quantity,f.code factory,l.code line,s.code station,
 e.serial,e.model,c.certificate,c.bias,pr.code product,pv.rev,cf.variant,
 rt.code route,st.operation,st.takt,dr.number drawing,dr.rev drawingRev,
 sp.rev specRevision,sp.lowerLimit,sp.upperLimit,sp.nominal,ap.priority,
 b.id bomId,ar.position,ar.torque,ar.tool,pt.code component,pt.grade,b.qty,
 rank() OVER(ORDER BY ap.priority DESC, sp.validFrom DESC,c.validFrom DESC) choice
FROM orders w
JOIN lines l ON l.id=w.line AND l.enabled=1
JOIN factories f ON f.id=l.factory AND f.enabled=1
JOIN configs cf ON cf.id=w.config
JOIN revisions pv ON pv.id=cf.revision AND pv.state='released'
JOIN products pr ON pr.id=pv.product
JOIN drawings dr ON dr.revision=pv.id AND dr.approved=1
JOIN points m ON m.drawing=dr.id AND m.seq=$point
JOIN units u ON u.id=m.unit
JOIN routes rt ON rt.config=cf.id AND rt.active=1
JOIN steps st ON st.route=rt.id AND st.seq=m.step
JOIN stations s ON s.line=l.id AND s.seq=st.seq
JOIN assets e ON e.station=s.id AND e.enabled=1
JOIN calibrations c ON c.asset=e.id AND c.validFrom<=$at AND c.validTo>$at AND c.passed=1
JOIN assembly ar ON ar.step=st.id AND ar.position=m.position
JOIN bom b ON b.id=ar.bom AND b.config=cf.id
JOIN parts pt ON pt.id=b.part AND pt.active=1
JOIN specs sp ON sp.point=m.id AND sp.validFrom<=$at AND sp.validTo>$at AND sp.approved=1
JOIN scopes ap ON ap.spec=sp.id AND (ap.line IS NULL OR ap.line=l.id) AND (ap.variant IS NULL OR ap.variant=cf.variant)
WHERE w.id=$line AND w.line=$line AND w.state='online' AND w.startDay<=$at AND w.endDay>$at
), chosen AS (SELECT * FROM candidates WHERE choice=1)
SELECT x.*,a.alternatives,a.supply,a.bestLead FROM chosen x JOIN (
SELECT t.bomId,count(*) alternatives,sum(h.stock) supply,min(h.days) bestLead FROM substitutes t
JOIN parts p ON p.id=t.part AND p.active=1
JOIN inventories h ON h.part=p.id AND h.approved=1
JOIN suppliers y ON y.id=h.supplier AND y.qualified=1
WHERE t.bomId IN (SELECT bomId FROM chosen) AND t.expires>$at GROUP BY t.bomId
) a ON a.bomId=x.bomId`
function query(stmt,v,line,point){
 const rows=stmt.all({line,point,at:v===1?20261215:20261216})
 if(rows.length!==1)throw Error('ambiguous or missing rule')
 return rows[0]
}
module.exports={sql,query,hash,open,pack,sample,judge,key}
