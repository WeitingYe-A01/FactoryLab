function batch(n){
 if(n<1000)return [64,5]
 if(n<10000)return [256,10]
 if(n<100000)return [512,15]
 return [n<500000?1024:2048,20]
}
function quota(pending,eps,free){
 if(free<512*1024*1024)return 500
 if(pending<15000)return 8000
 const factor=pending>40000?.8:pending>25000?1:1.2
 return Math.max(500,Math.min(8000,Math.round(factor*eps/5)))
}
module.exports={batch,quota}
