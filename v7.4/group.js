// Optional experiment. The only writer owns this connection.
const {tx}=require('./net')
function attach(d,arm){
 const stats={arm,commits:{},requests:0,packets:0,multi:0,joined:0,sharedClean:0}
 let phase='other',due=0
 const exec=d.exec.bind(d)
 d.exec=sql=>{
 if(sql!=='COMMIT')return exec(sql)
 const start=performance.now()
 exec(sql)
 const c=stats.commits[phase]??={count:0,ms:0}
 c.count++;c.ms+=performance.now()-start
 }
 function stage(label,fn){
 const prev=phase;phase=label
 try{return fn()}finally{phase=prev}
 }
 const wide=arm!=='base'&&arm!=='row',grouped=wide&&arm!=='wide',joint=['joint','all'].includes(arm)
 function receive(batch,persist,drain,clean){
 const count=batch.filter(x=>x.p.rows.length).length
 const combine=joint&&count>0
 let work=0,removed=0
 stage(combine?'joint':'receive',()=>tx(d,()=>{
 // Only previous READY events qualify. Refresh watermarks after projecting.
 if(combine)work=drain()
 persist()
 if(combine&&due){removed=clean()}
 }))
 stats.requests+=count
 if(count)stats.packets++
 if(count>1)stats.multi++
 if(work)stats.joined+=work
 if(combine&&due){due=0;stats.sharedClean+=removed}
 return removed
 }
 function archive(clean){
 if(arm==='all'){
 if(!due){due=Date.now();return 0}
 if(Date.now()-due<300)return 0
 due=0
 }
 return stage('clean',clean)
 }
 return {stats,stage,receive,archive,wide,grouped,joint}
}
// A failed set insert must roll back the whole projection (including proofs)
// before the per-event fallback runs inside the enclosing transaction.
function protectedBatch(d,fn){
 if(!d.isTransaction)return fn()
 d.exec('savepoint projection')
 try{const n=fn();d.exec('release projection');return n}
 catch(e){d.exec('rollback to projection; release projection');throw e}
}
module.exports={attach,protectedBatch}
