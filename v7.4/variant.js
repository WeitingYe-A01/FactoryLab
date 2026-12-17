module.exports=function variant(code='A'){
 if(!/^[A-J]$/.test(code))throw Error('unknown storage trial')
 return {code,thinProgress:'BCDEIJ'.includes(code),store:'CDEIJ'.includes(code),
 lean:'DEIJ'.includes(code),omit:'EIJ'.includes(code),
 checkpoint:({F:'4096',G:'fixed',H:'adaptive',I:'adaptive',J:'bounded'})[code]||'1000'}
}
