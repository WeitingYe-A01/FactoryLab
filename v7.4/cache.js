const {spawn}=require('node:child_process'),redis=require('./redis'),net=require('node:net')
const pause=ms=>new Promise(r=>setTimeout(r,ms))
async function start(){
 await new Promise((resolve,reject)=>{
 const s=net.createServer()
 s.once('error',reject).listen(19679,'127.0.0.1',()=>s.close(resolve))
 })
 const w=spawn('memurai.exe',['redis.conf'],{windowsHide:true,stdio:'ignore'})
 let fail
 w.on('error',e=>fail=e)
 for(let j=0;j<60;j++){
 if(fail)throw fail
 if(w.exitCode!==null)throw Error('Memurai exited '+w.exitCode)
 await pause(100)
 const info=await redis('INFO','server').catch(()=>null)
 if(info&&info.includes('process_id:'+w.pid+'\r'))return w
 }
 w.kill();throw Error('Redis identity mismatch')
}
module.exports={start,pause}
if(require.main===module)start().then(w=>{console.log('dedicated redis',w.pid);w.kill();process.exit()})
