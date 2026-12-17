const {post}=require('./net'),{pause}=require('./cache')
async function run(){
 for(const [n,mode] of [[10000,'A'],[10000,'B'],[10000,'C'],[100000,'C']]){
 if((await post(0,'/start',{n,mode,profile:n===100000?'fault':'normal'})).status!==200)throw Error('busy')
 let x
 do{await pause(500);x=await(await fetch('http://127.0.0.1:19200/stats')).json()}while(x.busy)
 console.log(x.run,n,mode,x.state,x.productionMs,x.syncMs,x.load)
 if(x.state!=='finished')throw Error(x.error)
 }
}
run()
