/* COTA'S KOMBAT — servidor online (zero dependências). Uso: node server.js  (PORT=3000) */
const http=require('http'),crypto=require('crypto'),fs=require('fs'),path=require('path');
const PORT=process.env.PORT||3000,DIR=__dirname;
function page(){const l=fs.readdirSync(DIR).filter(x=>/\.html?$/i.test(x));return l.includes('index.html')?'index.html':l.sort().pop()}
const CORS={'Access-Control-Allow-Origin':'*','Access-Control-Allow-Methods':'GET,OPTIONS','Access-Control-Allow-Headers':'*'};
const server=http.createServer((req,res)=>{
 if(req.method==='OPTIONS'){res.writeHead(204,CORS);res.end();return}
 if(req.url.split('?')[0]==='/health'){res.writeHead(200,Object.assign({'Content-Type':'text/plain','Cache-Control':'no-store'},CORS));res.end('cota-ws-1');return}
 const f=page();if(!f){res.statusCode=404;res.end('coloque o HTML do jogo ao lado do server.js');return}
 res.writeHead(200,Object.assign({'Content-Type':'text/html; charset=utf-8'},CORS));fs.createReadStream(path.join(DIR,f)).pipe(res)});

/* ---------- WebSocket mínimo (RFC 6455) ---------- */
const conns=new Set();
function Conn(sock){this.sock=sock;this.buf=Buffer.alloc(0);this.frag=[];this.alive=true;this.id=null;
 sock.on('data',d=>{this.buf=Buffer.concat([this.buf,d]);this.parse()});
 sock.on('close',()=>this.close());sock.on('error',()=>this.close())}
Conn.prototype.parse=function(){for(;;){const b=this.buf;if(b.length<2)return;
 const fin=b[0]&128,op=b[0]&15,mk=b[1]&128;let len=b[1]&127,off=2;
 if(len===126){if(b.length<4)return;len=b.readUInt16BE(2);off=4}
 else if(len===127){if(b.length<10)return;len=Number(b.readBigUInt64BE(2));off=10}
 if(len>2e6){this.sock.destroy();return}
 const ml=mk?4:0;if(b.length<off+ml+len)return;
 let p=b.subarray(off+ml,off+ml+len);
 if(mk){const m=b.subarray(off,off+4);p=Buffer.from(p);for(let i=0;i<p.length;i++)p[i]^=m[i&3]}
 this.buf=b.subarray(off+ml+len);this.alive=true;
 if(op===8){try{this.sock.end()}catch(e){}this.close();return}
 if(op===9){this.frame(10,p);continue}
 if(op===10)continue;
 if(op===1||op===2)this.frag=[p];else if(op===0)this.frag.push(p);
 if(fin&&op<=2){const t=Buffer.concat(this.frag).toString();this.frag=[];let m;try{m=JSON.parse(t)}catch(e){continue}
  try{onMsg(this,m)}catch(e){console.error(e)}}}};
Conn.prototype.frame=function(op,p){if(this.sock.destroyed)return;const n=p.length;let h;
 if(n<126)h=Buffer.from([128|op,n]);else if(n<65536){h=Buffer.alloc(4);h[0]=128|op;h[1]=126;h.writeUInt16BE(n,2)}
 else{h=Buffer.alloc(10);h[0]=128|op;h[1]=127;h.writeBigUInt64BE(BigInt(n),2)}
 try{this.sock.write(Buffer.concat([h,p]))}catch(e){}};
Conn.prototype.send=function(o){this.frame(1,Buffer.from(JSON.stringify(o)))};
Conn.prototype.close=function(){if(this.dead)return;this.dead=1;conns.delete(this);if(this.id&&this.id.conn===this)onDrop(this.id)};
server.on('upgrade',(req,sock)=>{const key=req.headers['sec-websocket-key'];if(!key){sock.destroy();return}
 sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: '+
  crypto.createHash('sha1').update(key+'258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')+'\r\n\r\n');
 sock.setNoDelay(true);conns.add(new Conn(sock))});
setInterval(()=>{for(const c of conns){if(!c.alive){c.sock.destroy();continue}c.alive=false;c.frame(9,Buffer.alloc(0))}},25000);

/* ---------- Lógica do jogo ---------- */
const rooms=new Map(),Q={c:[],r:[],x:[]},TL=[];
const tx=(id,o)=>{if(id&&id.conn)id.conn.send(o)};
const code=()=>{const a='ABCDEFGHJKLMNPQRSTUVWXYZ23456789';let s;do{s='';for(let i=0;i<5;i++)s+=a[crypto.randomInt(a.length)]}while(rooms.has(s));return s};
const tok=()=>crypto.randomBytes(8).toString('hex');
const clean=s=>String(s||'JOGADOR').replace(/[^\w \-À-ÿ]/g,'').slice(0,14)||'JOGADOR';
const other=(r,role)=>r.p[role==='h'?'g':'h'];
function ident(c,m){if(!c.id)c.id={conn:c,name:'JOGADOR',r:1000,room:null,role:'',qm:'',tn:null};c.id.conn=c;
 if(m.name!==undefined)c.id.name=clean(m.name);if(typeof m.r==='number')c.id.r=Math.max(0,Math.min(9999,m.r|0));return c.id}

function mkRoom(h,g,mode,ex){const r={code:code(),p:{h,g},tok:{h:tok(),g:tok()},mode,done:0,tm:{},tn:ex&&ex.tn,stage:ex&&ex.stage||''};
 rooms.set(r.code,r);if(h){h.room=r;h.role='h'}if(g){g.room=r;g.role='g'}return r}
function announce(r){for(const role of['h','g']){const me=r.p[role],o=other(r,role);
 tx(me,{k:'match',room:r.code,tok:r.tok[role],role,opp:o.name,or:o.r,mode:r.mode,stage:r.stage})}}
function unq(id){if(id.qm){const q=Q[id.qm];const i=q.indexOf(id);if(i>=0)q.splice(i,1);const m=id.qm;id.qm='';qCount(m)}
 const i=TL.indexOf(id);if(i>=0){TL.splice(i,1);tlCount()}}
function qCount(m){for(const id of Q[m])tx(id,{k:'q',n:Q[m].length})}
function tlCount(){for(const id of TL)tx(id,{k:'tn',st:'lobby',n:TL.length})}
function tryMatch(m){const q=Q[m],now=Date.now();
 for(let i=0;i<q.length;i++)for(let j=i+1;j<q.length;j++){const a=q[i],b=q[j];
  if(m==='r'){const w=Math.max(now-a.qt,now-b.qt)/1000;if(Math.abs(a.r-b.r)>150+25*w)continue}
  q.splice(j,1);q.splice(i,1);a.qm=b.qm='';qCount(m);announce(mkRoom(a,b,m));return tryMatch(m)}}
setInterval(()=>tryMatch('r'),2000);

function tnStart(ids){ids=ids.sort(()=>Math.random()-.5);const t={w:[]};ids.forEach(i=>i.tn=t);
 announce(mkRoom(ids[0],ids[1],'t',{tn:t,stage:'SEMIFINAL'}));announce(mkRoom(ids[2],ids[3],'t',{tn:t,stage:'SEMIFINAL'}))}
function tnResult(t,r,win,lose,walk){tx(lose,{k:'tn',st:'out',stage:r.stage});lose.tn=null;
 if(r.stage==='FINAL'){tx(win,{k:'tn',st:'champ',w:walk?1:0});win.tn=null;return}
 t.w.push(win);if(t.w.length===2)announce(mkRoom(t.w[0],t.w[1],'t',{tn:t,stage:'FINAL'}));else tx(win,{k:'tn',st:'wait',w:walk?1:0})}
function finish(r,w){if(r.done)return;r.done=1;const win=w===0?r.p.h:r.p.g,lose=w===0?r.p.g:r.p.h;if(r.tn)tnResult(r.tn,r,win,lose,0)}
function gone(id){const r=id.room;if(!r)return;id.room=null;clearTimeout(r.tm[id.role]);const o=other(r,id.role);
 if(!r.done){r.done=1;if(o&&o.room===r){if(r.tn)tnResult(r.tn,r,o,id,1);else tx(o,{k:'left'})}}
 if(!o||o.room!==r)rooms.delete(r.code)}
function onDrop(id){id.conn=null;unq(id);const r=id.room;if(!r)return;
 if(r.done||!other(r,id.role)){gone(id);return}
 tx(other(r,id.role),{k:'drop'});r.tm[id.role]=setTimeout(()=>gone(id),20000)}

function onMsg(c,m){const k=m.k,id=ident(c,m);
 if(k==='create'){gone(id);unq(id);const r=mkRoom(id,null,'f');tx(id,{k:'created',room:r.code,tok:r.tok.h})}
 else if(k==='join'){const r=rooms.get(String(m.room||'').toUpperCase());
  if(!r||r.p.g||r.done||r.mode!=='f')return tx(id,{k:'err',m:'SALA NÃO ENCONTRADA OU CHEIA'});
  gone(id);unq(id);r.p.g=id;id.room=r;id.role='g';tx(id,{k:'joined',room:r.code,tok:r.tok.g});
  tx(r.p.h,{k:'peer'});tx(r.p.h,{k:'info',opp:id.name,or:id.r});tx(id,{k:'info',opp:r.p.h.name,or:r.p.h.r})}
 else if(k==='q'&&Q[m.m]){gone(id);unq(id);id.qm=m.m;id.qt=Date.now();Q[m.m].push(id);qCount(m.m);tryMatch(m.m)}
 else if(k==='tq'){gone(id);unq(id);TL.push(id);if(TL.length>=4)tnStart(TL.splice(0,4));else tlCount()}
 else if(k==='rejoin'){const r=rooms.get(m.room);const t=r&&r.p[m.role];
  if(!r||!t||r.tok[m.role]!==m.tok)return tx(id,{k:'err',m:'SALA ENCERRADA'});
  if(t.conn&&t.conn!==c){t.conn.id=null;t.conn.sock.destroy()}t.conn=c;c.id=t;clearTimeout(r.tm[m.role]);
  tx(t,{k:'rejoined'});tx(other(r,m.role),{k:'back'})}
 else if(k==='bye'){unq(id);gone(id)}
 else if(id.room&&!id.room.done||id.room&&k==='over'){const r=id.room,o=other(r,id.role);
  if(k==='over'){if(id.role!=='h')return;tx(o,m);finish(r,m.w?1:0)}
  else if(['i','a','s','char','start'].includes(k))tx(o,m)}}

process.on('uncaughtException',e=>console.error('erro:',e));
server.listen(PORT,'0.0.0.0',()=>console.log('COTA\'S KOMBAT online na porta '+PORT));
