// Deljenje deluje lokalno. Datoteka se pošlje šele po izbiri v sistemskem meniju.
const Studio=(()=>{
  const el=id=>document.getElementById(id);
  const names={score:'Končni rezultat',turn:'Preobrat tekme',star:'Igralec tekme',player:'Profil igralca',record:'Strelski rekord sezone',five:'Peterka kroga'};
  const {esc,fmt}=Court;
  let generation=0,frame,rec,stream,active=null;
  function cancel(){
    generation++;
    cancelAnimationFrame(frame);
    if(rec&&rec.state!=='inactive')rec.stop();
    stream?.getTracks().forEach(t=>t.stop());
    rec=stream=active=null;
  }
  function pick(kind){
    let opts=[];
    const ms=allMatches.filter(m=>m.status==='FINISHED').sort((a,b)=>Date.parse(b.dateTime)-Date.parse(a.dateTime));
    if(kind==='player')opts=getLeaguePlayers().filter(p=>p[F.T]).sort((a,b)=>a[F.name].localeCompare(b[F.name],'sl')).map(p=>[p[F.pid],p[F.name]+' · '+p[F.team]]);
    else if(kind==='five')opts=[...new Set(ms.filter(isRegular).map(m=>m.round))].sort((a,b)=>b-a).map(r=>[r,r+'. krog']);
    else opts=ms.map(m=>[m.id,getRoundLabel(m)+' · '+Court.teams(m).join(' – ')]);
    Court.popup('Ustvari zgodbo',opts.length?`<label class="ct-search">${kind==='player'?'Igralec':kind==='five'?'Krog rednega dela':'Tekma'}
       <select id="ct-select" class="ct-select">${opts.map(([i,t])=>`<option value="${i}">${esc(t)}</option>`).join('')}</select></label>
       <button class="ct-btn ct-primary" onclick="Studio.open('${kind}',+document.getElementById('ct-select').value)">Prikaži →</button>`:'Za izbrano sezono še ni podatkov.');
  }
  const isRegular=m=>m.competitions?.[0]?.competitionPhaseName==='Redni del';
  function getData(kind,id){
    const isPlayer=['player','record'].includes(kind),five=kind==='five';
    const list=five?(id?allMatches.filter(m=>m.status==='FINISHED'&&m.round===id&&isRegular(m)):Court.selection()):[];
    let m=five?list[0]:isPlayer?null:Court.match(id);
    const used=new Set();
    const rows=Court.performances(five?list:m?[m]:[]).filter(r=>!used.has(r.p[F.pid])&&used.add(r.p[F.pid])).slice(0,5);
    const p=isPlayer?Court.player(id):kind==='star'?rows[0]?.p:null;
    const g=kind==='record'?Court.games(id).sort((a,b)=>b.pts-a.pts)[0]:kind==='star'?rows[0]?.g:null;
    if(g)m=g.m;
    const turn=m?Court.turning(m):null;
    if((!m&&!p)||(kind==='record'&&!g)||(kind==='star'&&!p)||(kind==='turn'&&!turn?.down)||(five&&rows.length<5))return null;
    const options=five?['five']:isPlayer?['player','record']:['score',...(rows.length?['star']:[]),...(turn?.down?['turn']:[])];
    return {kind,id,m,p,g,turn,options,rows,lg:getLg().short,season:seasonLabel(),full:leagueHasFullStats(),images:new Map()};
  }
  function videoType(){
    if(!window.MediaRecorder?.isTypeSupported||!HTMLCanvasElement.prototype.captureStream)return '';
    return ['video/mp4;codecs=avc1.42002a','video/mp4','video/webm;codecs=vp8','video/webm'].find(t=>MediaRecorder.isTypeSupported(t))||'';
  }
  function load(src){
    return new Promise(resolve=>{
      if(!src)return resolve(null);
      const img=new Image();img.onload=()=>resolve(img);img.onerror=()=>resolve(null);img.src=src;
    });
  }
  async function open(kind,id){
    cancel();
    const token=generation,d=getData(kind,id);
    if(!d)return Court.popup(names[kind],'Za to kartico še ni dovolj zabeleženih nastopov.');
    const mime=videoType();
    Court.popup('Deli zgodbo',`<div class="ct-film-panel">
      <div class="ct-actions">${d.options.map(k=>`<button class="ct-btn" aria-pressed="${k===kind}" onclick="Studio.open('${k}',${+id||0})">${names[k]}</button>`).join('')}</div>
      <canvas class="ct-film" id="ct-output" width="1080" height="1920" role="img" aria-label="${names[kind]}"></canvas>
      <div class="ct-actions" id="ct-output-tools"></div>
      <div class="ct-meta" role="status" id="ct-output-status">Pripravljam kartico …</div></div>`);
    const teamImages=d.m?Court.teams(d.m):[];
    const people=kind==='five'?d.rows.map(r=>r.p):d.p?[d.p]:[];
    await Promise.all([document.fonts.load('700 48px "Barlow Condensed"'),document.fonts.load('600 26px Inter'),
      ...teamImages.map(async t=>d.images.set(t,await load(teamLogoLocal(t)?.local))),
      ...people.map(async p=>{const pid=p[F.pid];d.images.set(pid,await load(playerCutoutUrl(pid))||await load(playerPhotoUrl(pid)))})]).catch(()=>{});
    if(token!==generation||!el('ct-output'))return;
    const cv=el('ct-output');active={d,cv,mime,token};
    draw(d,cv,1);
    el('ct-output-tools').innerHTML=`<button class="ct-btn ct-primary" onclick="Studio.save(false)">Shrani PNG</button>
       ${navigator.share?'<button class="ct-btn" onclick="Studio.save(true)">Deli sliko ↗</button>':''}
       <button class="ct-btn" onclick="Studio.run(false)">▶ Predogled</button>
       ${mime?'<button class="ct-btn" onclick="Studio.run(true)">Ustvari video</button>':''}`;
    status(mime?'1080 × 1920 · 5 sekund · '+(mime.includes('mp4')?'MP4':'WebM'):'1080 × 1920 · Ta brskalnik podpira izvoz slike.');
  }
  function status(text){if(el('ct-output-status'))el('ct-output-status').textContent=text}
  function draw(d,cv,t){
    const c=cv.getContext('2d'),{kind,m,p,g,rows,turn,images}=d;
    const white='#fbfaf8',mut='#b6bed0',orange='#ff8649',blue='#88bbff';
    const ease=(start,end)=>1-(1-Math.max(0,Math.min(1,(t-start)/(end-start))))**3;
    const text=(s,y,size,color=white,x=540,w=924,align='center',small=false)=>{
      c.font=`${small?600:700} ${size}px ${small?'Inter':'"Barlow Condensed"'},sans-serif`;
      c.textAlign=align;c.textBaseline='middle';c.fillStyle=color;c.fillText(String(s),x,y,w);
    };
    const rect=(x,y,w,h,r,color)=>{c.fillStyle=color;c.beginPath();c.roundRect(x,y,w,h,r);c.fill()};
    const photo=(id,x,y,w,h)=>{
      const im=images.get(id);if(!im)return;
      const scale=Math.min(w/im.width,h/im.height);
      c.drawImage(im,x-im.width*scale/2,y+(h-im.height*scale)/2,im.width*scale,im.height*scale);
    };
    const bg=c.createLinearGradient(0,0,1080,1850);bg.addColorStop(0,'#1c2638');bg.addColorStop(.52,'#10151f');bg.addColorStop(1,'#080b10');c.fillStyle=bg;c.fillRect(0,0,1080,1920);
    c.save();c.translate(835,590);c.rotate(-.43);c.strokeStyle='#ffffff12';c.lineWidth=3;
    for(const r of [184,445,466,715]){c.beginPath();c.arc(0,0,r,0,Math.PI*2);c.stroke()}
    c.fillStyle='#ffffff12';c.fillRect(-1200,0,2400,4);c.fillRect(0,-1200,4,2400);c.restore();
    rect(76,157,72+120*ease(0,.15),10,4,orange);
    text('SLOVENSKA KOŠARKA',218,42,white,76,650,'left');
    text(d.lg+'   /   '+d.season,218,28,mut,1004,345,'right',true);
    if(kind==='pack'){
      text(d.title.toLocaleUpperCase('sl'),357,89,orange);
      text(d.round+'. KOLO   /   '+d.completed+' OD '+d.total+' TEKEM',444,34,mut,540,914,'center',true);
      const list=rows.length?rows:[['Ni dovolj podatkov','']];
      if(p){
        const id=p[F.pid];
        if(images.get(id))photo(id,540,530,880,690);
        else text(p[F.team],935,86,mut);
        text(list[0][0],1330,97);
        text(list[0][1],1480,67,orange);
      }else{
        const h=Math.min(196,1110/list.length),top=1080-h*list.length/2;
        list.forEach(([a,b],i)=>{
          const y=top+i*h;
          rect(64,y,952,h*.92,Math.min(18,h*.16),i%2?'#1b2432':'#242f41');
          if(h>=96&&a.length+b.length>34){
            text(a,y+h*.29,Math.min(53,h*.42),white,100,868,'left');
            text(b,y+h*.68,Math.min(49,h*.38),orange,100,868,'left');
          }else{
            text(a,y+h*.47,Math.min(52,h*.72),white,96,b?618:875,'left');
            text(b,y+h*.47,Math.min(52,h*.70),orange,979,248,'right');
          }
        });
      }
      rect(76,1685,928,2,1,'#333c4b');
      text('Blaž Erčulj    /    Slovenska košarka',1741,33,mut);
      return;
    }
    text(names[kind].toLocaleUpperCase('sl'),357,89,orange);
    const stamp=m?getRoundLabel(m)+'   /   '+new Date(m.dateTime).toLocaleDateString('sl-SI'):d.lg;
    text(kind==='five'?getRoundLabel(m):kind==='player'?p[F.team]:stamp,444,34,mut,540,914,'center',true);
    if(kind==='five'){
      rows.forEach(({p,g},i)=>{
        const y=550+196*i;
        c.save();c.globalAlpha=ease(.03+i*.105,.25+i*.105);c.translate(0,40*(1-c.globalAlpha));
        rect(66,y,948,176,25,'#222b39');
        photo(p[F.pid],159,y+9,140,158);
        text(p[F.name].toLocaleUpperCase('sl'),y+65,52,white,257,526,'left');
        text(g.team,y+121,29,mut,257,540,'left',true);
        text(g.pts,y+84,80,orange,947,113,'right');
        const fill=ease(.09+i*.09,.36+i*.09);
        if(fill)rect(256,y+158,650*fill*(g.pts/Math.max(1,...rows.map(r=>r.g.pts))),5,2,orange);
        c.restore();
      });
      text(d.full?'Game Score · zmaga +10 %    /    Točke':'Točke · zmaga +10 %    /    Točke',1587,29,mut,540,925,'center',true);
    }else if(p){
      const n=p[F.T]||1;
      const metrics=kind==='record'?[[g.pts,'TOČKE']]:g?(d.full?[[g.pts,'TOČKE'],[g.reb,'SKOKI'],[g.ast,'PODAJE']]:[[g.pts,'TOČKE']]):(d.full?[[p[F.toc]/n,'TOČKE'],[(p[F.nap]+p[F.obr])/n,'SKOKI'],[p[F.pod]/n,'PODAJE']]:[[p[F.toc]/n,'TOČKE'],[p[F.fg3m]/n,'TROJKE'],[p[F.ftm]/n,'ZADETI PM']]);
      const name=p[F.name].split(' '),last=name.pop(),team=g?.team||p[F.team];
      c.save();c.beginPath();c.arc(540,791,284,0,2*Math.PI);c.clip();c.fillStyle='#29374a';c.fillRect(220,500,640,600);
      if(images.get(p[F.pid]))photo(p[F.pid],540,508,674,728);
      else if(images.get(team))photo(team,540,560,436,436);
      else text((name[0]?.[0]||'')+last[0],780,223,mut);
      c.restore();
      text(name.join(' ').toLocaleUpperCase('sl'),1155,55,mut);
      text(last.toLocaleUpperCase('sl'),1251,126);
      text(g?team+'   /   '+Court.other(m,team):nTekem(n)+'   /   Povprečje na tekmo',1355,32,mut,540,918,'center',true);
      metrics.forEach(([val,label],i)=>{
        const x=80+(920/metrics.length)*(i+.5);
        const u=ease(.07+i*.15,.38+i*.15);
        c.save();c.globalAlpha=u;c.translate(0,45*(1-u));
        text(fmt(val),1480,114,orange,x,270);
        text(label,1576,32,white,x,270);
        if(u)rect(x-97,1623,194*u,6,3,orange);
        c.restore();
      });
    }else{
      const names=Court.teams(m);
      names.forEach((v,i)=>{
        const x=i?778:302;
        if(images.get(v))photo(v,x,567,288,288);else text(v.substring(0,3).toUpperCase(),718,112,mut,x,395);
        text(v.toLocaleUpperCase('sl'),935,52,white,x,425);
      });
      const point=turn?.points[Math.round((turn.points.length-1)*Math.min(1,t/.79))];
      c.save();c.globalAlpha=ease(0,.14);
      text(point?point.score1+' : '+point.score2:Court.result(m),1125,214);
      text(t>=.79||!point?'KONČANO':point.minute+'. MINUTA',1280,38,mut);
      c.restore();
      if(turn){
        const max=Math.max(1,...turn.diffs.map(Math.abs)),width=904/turn.diffs.length;
        turn.diffs.forEach((v,i)=>{
          const height=Math.max(2,106*Math.abs(v)/max);
          rect(88+i*width,1440-(v>0?height:0),width*.72,height,3,i>Math.round((turn.diffs.length-1)*t/.79)?'#2a303d':v>0?orange:blue);
        });
        text(kind==='turn'?turn.team+'   /   Od −'+turn.down+' do zmage':'Razlika v točkah   /   '+turn.team,1616,33,mut,540,902,'center',true);
      }else{text('ZMAGA   /   '+names[Number(m.firstTeamScore<m.secondTeamScore)],1470,57,orange)}
    }
    rect(76,1685,928,2,1,'#333c4b');
    text('by Blaž Erčulj',1741,28,white,76,285,'left',true);
    text('blazerculj-max.github.io/Statistika-OTP/',1741,24,mut,1004,635,'right',true);
  }
  function download(blob,name){
    const a=document.createElement('a');a.href=URL.createObjectURL(blob);a.download=name;a.click();setTimeout(()=>URL.revokeObjectURL(a.href),60000);
  }
  async function share(blob,name){
    const f=new File([blob],name,{type:blob.type});
    if(navigator.canShare?.({files:[f]})){
      try{await navigator.share({files:[f],title:'Slovenska košarka'});return}catch(e){if(e.name==='AbortError')return}
    }
    download(blob,name);status('Datoteka je pripravljena za prenos.');
  }
  function save(send){
    if(!active)return;
    const {cv,d,token}=active;draw(d,cv,1);
    cv.toBlob(blob=>{
      if(!blob||token!==generation)return;
      const name='SKL-'+d.kind+'.png';
      if(send)share(blob,name);else download(blob,name);
    },'image/png');
  }
  function busy(value){el('ct-pop-body')?.querySelectorAll('button').forEach(b=>b.disabled=value)}
  function movie(send){
    if(!active?.blob)return;
    const name='SKL-'+active.d.kind+(active.mime.includes('mp4')?'.mp4':'.webm');
    if(send)share(active.blob,name);else download(active.blob,name);
  }
  function run(record){
    if(!active)return;
    const {d,cv,mime,token}=active;
    busy(true);
    function fail(){
      if(token!==generation)return;
      cancelAnimationFrame(frame);stream?.getTracks().forEach(t=>t.stop());
      draw(d,cv,1);busy(false);status('Snemanje ni uspelo. Sliko lahko shraniš kot PNG.');
    }
    if(record){
      try{
        const chunks=[];
        stream=cv.captureStream(24);
        rec=new MediaRecorder(stream,{mimeType:mime,videoBitsPerSecond:5500000});
        rec.ondataavailable=e=>{if(e.data.size)chunks.push(e.data)};
        rec.onerror=fail;
        rec.onstop=()=>{
          if(token!==generation)return;
          stream.getTracks().forEach(t=>t.stop());
          if(!chunks.length)return fail();
          active.blob=new Blob(chunks,{type:mime.split(';')[0]});
          busy(false);
          el('ct-output-tools').innerHTML=`<button class="ct-btn ct-primary" onclick="Studio.movie(false)">Shrani video</button>${navigator.share?'<button class="ct-btn" onclick="Studio.movie(true)">Deli video ↗</button>':''}<button class="ct-btn" onclick="Studio.open('${d.kind}',${+d.id||0})">Nazaj na sliko</button>`;
          status('Video je pripravljen · '+(active.blob.size/1e6).toFixed(1)+' MB');
        };
        draw(d,cv,0);rec.start();
      }catch{return fail()}
    }
    const start=performance.now();
    function tick(now){
      if(token!==generation)return;
      const t=Math.max(0,Math.min(1,(now-start)/5000));
      draw(d,cv,t);status((record?'Ustvarjanje videa':'Predogled')+' · '+Math.round(t*100)+' %');
      if(t<1)frame=requestAnimationFrame(tick);
      else if(record){if(rec?.state==='recording')rec.stop();else fail()}
      else{busy(false);status('1080 × 1920 · 5 sekund')}
    }
    frame=requestAnimationFrame(tick);
  }
  // ZIP brez ponovnega stiskanja že stisnjenih PNG. Imena so v ASCII.
  function zip(files){
    const table=Uint32Array.from({length:256},(_,i)=>{
      for(let j=0;j<8;j++)i=i&1?(i>>>1)^0xedb88320:i>>>1;
      return i;
    });
    function header(...fields){
      const a=new Uint8Array(fields.reduce((s,[n])=>s+n,0)),d=new DataView(a.buffer);
      let offset=0;
      for(const [n,v] of fields){d[n===2?'setUint16':'setUint32'](offset,v,true);offset+=n}
      return a;
    }
    const chunks=[],dir=[];let offset=0;
    for(const [file,data] of files){
      const name=new TextEncoder().encode(file);
      let crc=0xffffffff;
      for(const b of data)crc=(crc>>>8)^table[(crc^b)&255];
      const fields=[[2,20],[2,0],[2,0],[2,0],[2,33],[4,~crc],[4,data.length],[4,data.length],[2,name.length],[2,0]];
      const h=header([4,0x04034b50],...fields);
      chunks.push(h,name,data);
      dir.push(header([4,0x02014b50],[2,20],...fields,[2,0],[2,0],[2,0],[4,0],[4,offset]),name);
      offset+=h.length+name.length+data.length;
    }
    const end=header([4,0x06054b50],[2,0],[2,0],[2,files.length],[2,files.length],[4,dir.reduce((s,x)=>s+x.length,0)],[4,offset],[2,0]);
    return new Blob([...chunks,...dir,end],{type:'application/zip'});
  }
  async function bundle(slides,round,completed,total,progress){
    const files=[],cv=document.createElement('canvas'),league=currentLeague;
    cv.width=1080;cv.height=1920;
    const d={lg:getLg().short,season:seasonLabel(),kind:'pack',images:new Map(),round,completed,total};
    const people=slides.map(s=>s[2]).filter(Boolean);
    await Promise.all([document.fonts.ready,...people.map(async p=>{
      const id=p[F.pid],src=playerCutoutUrl(id)||playerPhotoUrl(id);
      if(src&&new URL(src,location.href).origin===location.origin)d.images.set(id,await load(src));
    })]);
    for(const [i,[title,rows,p]] of slides.entries()){
      progress.textContent=`${i+1} / 7 · ${title}`;
      draw({...d,title,p,rows:rows.filter(Boolean)},cv,1);
      const blob=await new Promise(r=>cv.toBlob(r,'image/png'));
      files.push([`0${i+1}-${['rezultati','lestvica','mvp','peterka','presenecenje','u21','rekordi'][i]}.png`,new Uint8Array(await blob.arrayBuffer())]);
    }
    download(zip(files),`${league}-kolo-${round}.zip`);
    progress.textContent='Paket sedmih slik je pripravljen.';
  }
  return {bundle,open,pick,cancel,run,save,movie};
})();
