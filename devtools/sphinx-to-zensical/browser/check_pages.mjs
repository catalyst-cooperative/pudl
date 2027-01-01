import {spawn} from 'node:child_process'; import fs from 'node:fs';
const B='http://localhost:8766/';
const c=spawn('/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',['--headless=new','--remote-debugging-port=9333','--user-data-dir=/tmp/cdp-prof','--no-first-run','about:blank'],{stdio:'ignore'});
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
let t; for(let i=0;i<40&&!t;i++){await sleep(250);try{t=(await (await fetch('http://localhost:9333/json')).json()).find(x=>x.type=='page')}catch{}}
const ws=new WebSocket(t.webSocketDebuggerUrl); await new Promise(r=>ws.onopen=r);
let id=0;const p={};ws.onmessage=e=>{const m=JSON.parse(e.data);if(m.id)p[m.id](m.result??m.error)};
const s=(method,params={})=>new Promise(r=>{p[++id]=r;ws.send(JSON.stringify({id,method,params}))});
const ev=async x=>{const r=await s('Runtime.evaluate',{expression:x,awaitPromise:true,returnByValue:true});return r.exceptionDetails?JSON.stringify(r.exceptionDetails).slice(0,400):r.result.value};
const go=async(u,w=1400,h=850,dark=false,wait=2500)=>{await s('Emulation.setDeviceMetricsOverride',{width:w,height:h,deviceScaleFactor:1,mobile:w<600});await s('Emulation.setEmulatedMedia',{features:[{name:'prefers-color-scheme',value:dark?'dark':'light'}]});await s('Page.navigate',{url:B+'404.html'});await sleep(500);await ev('localStorage.clear()');await s('Page.navigate',{url:B+u});await sleep(wait)};
const shot=async f=>{const r=await s('Page.captureScreenshot',{format:'png'});fs.writeFileSync('/tmp/shots/'+f+'.png',Buffer.from(r.data,'base64'))};
fs.mkdirSync('/tmp/shots',{recursive:true}); await s('Page.enable');
try{
await go('data_access.html');await shot('light');
await go('data_access.html',1400,850,true);await shot('dark');
await go('methodology/entity_resolution.html',1400,850,true);await ev(`document.querySelector('.diagram').scrollIntoView({block:"center"})`);await sleep(300);await shot('diag-dark');
await go('index.html',420,800);await shot('mobile');await ev(`document.querySelector('label.md-header__button[for=__drawer]').click()`);await sleep(600);await shot('drawer');
await go('methodology/entity_resolution.html');
console.log('diagrams',await ev(`document.querySelectorAll('.diagram__open').length+' '+document.querySelectorAll('div.mermaid').length`));
await ev(`document.querySelector('.diagram').scrollIntoView({block:"center"})`);await sleep(300);await shot('diag-inline');
await ev(`document.querySelector('.diagram__open').click()`);await sleep(500);await shot('diag-open');
for(let i=0;i<3;i++)await s('Input.dispatchMouseEvent',{type:'mouseWheel',x:700,y:400,deltaX:0,deltaY:-120});
await s('Input.dispatchMouseEvent',{type:'mousePressed',x:700,y:400,button:'left',clickCount:1});await s('Input.dispatchMouseEvent',{type:'mouseMoved',x:600,y:450,button:'left',buttons:1});await s('Input.dispatchMouseEvent',{type:'mouseReleased',x:600,y:450,button:'left'});
await sleep(300);console.log(await ev(`document.querySelector('dialog .mermaid').style.transform`));await shot('diag-zoom');
await ev(`[...document.querySelectorAll('dialog button')].at(-1).click()`);await sleep(300);console.log('closed',await ev(`document.querySelectorAll('dialog').length+' '+document.querySelectorAll('.diagram .mermaid').length`));
await go('data_dictionaries/pudl_db.html',1400,850,false,9000);
console.log('tab ms',await ev(`(async()=>{const o=[];const l=[...document.querySelectorAll('.tabbed-labels label')];for(const i of [1,2,1]){const t=performance.now();l[i].click();await new Promise(r=>requestAnimationFrame(()=>setTimeout(r,0)));o.push(Math.round(performance.now()-t))}return o.join(' ')+' of '+l.length+' tabs; changed sets: '+[...document.querySelectorAll('.tabbed-set')].filter(s=>!s.querySelector('input').checked).length})()`));
}finally{ws.close();c.kill()}
