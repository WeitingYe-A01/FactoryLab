// Simulator supervisor retains the latest committed sequence it has observed.
function check(d,expected){
 const seq=d.prepare('select seq from witness').get().seq
 if(!Number.isSafeInteger(expected)||seq<expected)throw Error('stale gateway copy')
 return seq
}
module.exports=check
