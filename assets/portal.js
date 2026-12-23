// Skupni pogled lig in dodatki profilov. Večje analize naložimo ob prvem obisku.
const Portal=(()=>{
  const {esc,teams,result}=Court, el=id=>document.getElementById(id);
  const links={dan:'Tekmovalni dan',forma:'Forma igralcev',simulator:'Simulator',skavt:'Skavtsko poročilo',utrinki:'Zanimivosti'};
  const key=()=>currentLeague+'/'+_currentSeason;
  let info={},dayGames=[],daySid,chosen='',filter='',status='',panel='',loader,seq=0;
  const live=new Map();
  const day=d=>new Date(d).toLocaleDateString('sv-SE',{timeZone:'Europe/Ljubljana'});
  const relative=i=>day(Date.parse(day(Date.now())+'T12:00Z')+86400000*i);
  async function prepare(){
    if(_currentSeason!==SEASON_ID||!/^liga[123]$/.test(currentLeague))return;
    const k=key();
    if(info[k])return;
    try{
      const data=await fetch('data/strani/'+currentLeague+'.json').then(r=>r.json());
      if(data.seasonId===SEASON_ID)info[k]=data;
      if(k===key()){
        document.querySelectorAll('[data-dres]').forEach(n=>n.outerHTML=jersey(+n.dataset.dres,n.classList.contains('pl-number')));
        const box=el('pl-repair');
        if(box&&fix(+box.dataset.mid))box.outerHTML=Court.replay(Court.match(+box.dataset.mid));
      }
    }catch{}
  }
  function fix(id){return info[key()]?.fixes?.[id]}
  function jersey(pid,small=false){
    const pair=info[key()]?.jerseys?.[pid];
    return `<span class="${small?'pl-number':'pl-jersey'}" data-dres="${pid}" title="Številka v zadnjem razpoložljivem zapisniku">${pair?'#'+esc(pair[1]):''}</span>`;
  }
  function share(kind,id){
    if(_currentSeason!==SEASON_ID||!id)return '';
    return `<button class="ct-btn" data-url="data/strani/${currentLeague}-${kind}-${+id}.html" onclick="Portal.copy(this)">Deli povezavo ↗</button>`;
  }
  function team(t){
    const m=allMatches.find(m=>teams(m).includes(t));
    return `<button class="ct-btn" data-club="${esc(t)}" onclick="Portal.scout(this.dataset.club)">Skavtsko poročilo →</button>`+share('ekipa',m?.[m.firstTeamName===t?'firstTeamTeamId':'secondTeamTeamId']);
  }
  async function copy(b){
    const url=new URL(b.dataset.url,location.href).href;
    try{if(navigator.share)return await navigator.share({url});await navigator.clipboard.writeText(url);b.textContent='Povezava kopirana ✓'}
    catch(e){if(e.name!=='AbortError')prompt('Kopiraj povezavo',url)}
  }
  const quick=()=>`<div class="pl-links">${Object.entries(links).map(([k,v])=>`<button onclick="showTab('${k}')">${v} ↗</button>`).join('')}<button onclick="showTab('social')">Slike kroga ↗</button></div>`;
  function compact(toggle=false){
    try{
      if(toggle)localStorage.setItem('skl-dense',String(!document.documentElement.classList.contains('pl-dense')));
      document.documentElement.classList.toggle('pl-dense',localStorage.getItem('skl-dense')==='true');
    }catch{if(toggle)document.documentElement.classList.toggle('pl-dense')}
    document.querySelectorAll('.pl-compact').forEach(b=>b.setAttribute('aria-pressed',document.documentElement.classList.contains('pl-dense')));
  }
  function clock(m){
    const ls=live.get(+m.id)||liveScores[m.id]||{};
    if(m.status!=='LIVE'&&!ls.isLive||ls.ended)return '';
    return `<div class="pl-clock"><b>● V živo</b><strong>${esc(ls.score1??m.firstTeamScore??'–')} : ${esc(ls.score2??m.secondTeamScore??'–')}</strong><b>${[ls.quarter?esc(ls.quarter)+'. četrtina':'',esc(ls.time)].filter(Boolean).join(' · ')}</b>${ls.action?`<span>${esc(ls.action)}</span>`:''}</div>`;
  }
  function update(msg){
    const id=+msg.matchId,old=live.get(id)||dayGames.find(m=>m.id===id)||Court.match(id)||{};
    const a=old.score1??old.firstTeamScore,b=old.score2??old.secondTeamScore;
    const next={...old,...msg,isLive:msg.started&&!msg.ended};
    if(msg.score1==null){next.score1=a;next.score2=b}
    if(!msg.quarter)next.quarter=old.quarter;
    if(!msg.time)next.time=old.time;
    const inc1=msg.score1-a,inc2=msg.score2-b;
    const basket=a!=null&&b!=null&&((inc1>0&&inc1<=3&&inc2===0)||(inc2>0&&inc2<=3&&inc1===0));
    next.action=msg.action||(basket?(inc1?old.firstTeamName:old.secondTeamName)+' +'+(inc1||inc2):old.action);
    live.set(id,next);
    const box=el('pl-tv-'+id);
    if(box)box.innerHTML=clock({id});
    const m=Court.match(id);
    if(!m&&(next.isLive||next.ended)&&dayGames.some(g=>g.id===id))liveScores[id]={...liveScores[id],...next,ticker:liveScores[id]?.ticker||[]};
    if(active('dan'))paintDay();
  }
  const active=k=>el('tab-'+k)?.classList.contains('active');
  async function schedule(quiet=false){
    const sid=_currentSeason,r=++seq;
    if(!quiet)el('pl-dan').innerHTML='<p class="ct-meta">Nalagam razpored treh lig …</p>';
    try{
      let games;
      if(sid===SEASON_ID){
        const d=await fetch('data/strani/dan.json',{cache:'no-cache'}).then(r=>r.json());
        if(sid!==d.seasonId)throw Error();
        games=d.matches;
      }else games=(await Promise.all(['liga1','liga2','liga3'].map(async lg=>(await fetch(seasonStatsUrl(lg,sid)).then(r=>r.json())).allMatches.map(m=>({...m,lg}))))).flat();
      if(r!==seq||sid!==_currentSeason)return;
      if(daySid!==sid)chosen=sid===SEASON_ID?relative(0):day(games.map(m=>m.dateTime).sort().at(-1));
      daySid=sid;dayGames=games.filter(m=>m.dateTime).map(m=>({...m,date:day(m.dateTime)}));
      subscribeToLiveMatches();if(quiet)paintDay();else controls();
    }catch{if(!quiet&&r===seq)el('pl-dan').innerHTML='<button class="ct-btn" onclick="Portal.schedule()">Razpored ni dosegljiv · poskusi znova</button>'}
  }
  function controls(){
    const date=chosen;
    const sel=(key,label,values,selected)=>`<select aria-label="${label}" onchange="Portal.set('${key}',this.value)">${Object.entries(values).map(([k,v])=>`<option value="${k}" ${k===selected?'selected':''}>${v}</option>`).join('')}</select>`;
    el('pl-dan').innerHTML=`<div class="pl-controls">${['Včeraj','Danes','Jutri'].map((v,i)=>`<button aria-pressed="${date===relative(i-1)}" onclick="Portal.set('date','${relative(i-1)}')">${v}</button>`).join('')}<input type="date" aria-label="Datum tekem" value="${date}" onchange="Portal.set('date',this.value)">
    ${sel('league','Liga',{'':'Vse lige',liga1:'Liga OTP banka',liga2:'2. SKL',liga3:'3. SKL'},filter)}
    ${sel('status','Stanje',{'':'Vse tekme',LIVE:'V živo',FINISHED:'Končane',PLAN:'Prihodnje',TIME:'Brez ure',STAR:'Moji klubi'},status)}</div><div id="pl-games"></div>`;
    paintDay();
  }
  function set(k,v){
    if(k==='date'&&v){chosen=v;_routeWrite([currentLeague,'dan',chosen])}
    if(k==='league')filter=v;
    if(k==='status')status=v;
    controls();
  }
  function paintDay(){
    const root=el('pl-games');if(!root||daySid!==_currentSeason)return;
    const games=dayGames.filter(m=>!filter||m.lg===filter).map(m=>{
      const ls=live.get(m.id)||liveScores[m.id]||{};
      const state=ls.ended?'FINISHED':ls.isLive?'LIVE':m.status;
      return {...m,status:state,firstTeamScore:ls.score1??m.firstTeamScore,secondTeamScore:ls.score2??m.secondTeamScore,star:Court.followed(m.lg,m)};
    }).filter(m=>!status||m.status===status||status==='PLAN'&&!['LIVE','FINISHED'].includes(m.status)||status==='STAR'&&m.star||status==='TIME'&&brezUre(m.dateTime));
    const dates=[...new Set(games.map(m=>m.date))].sort();
    const jump=(d,t)=>d?`<button class="ct-btn" onclick="Portal.set('date','${d}')">${t} · ${new Date(d+'T12:00Z').toLocaleDateString('sl-SI',{day:'numeric',month:'short'})}</button>`:'';
    const list=games.filter(m=>m.date===chosen).sort((a,b)=>+b.star- +a.star||+(b.status==='LIVE')- +(a.status==='LIVE')||+brezUre(a.dateTime)- +brezUre(b.dateTime)||a.dateTime.localeCompare(b.dateTime));
    const heading=new Date(chosen+'T12:00Z').toLocaleDateString('sl-SI',{weekday:'long',day:'numeric',month:'long',year:'numeric',timeZone:'Europe/Ljubljana'});
    root.innerHTML=`<div class="pl-daytitle">${esc(heading)} · ${nTekem(list.length)}</div><div class="ct-actions">${jump(dates.filter(d=>d<chosen).at(-1),'← Prejšnji dan tekem')}${jump(dates.find(d=>d>chosen),'Naslednji dan tekem →')}</div>
    <div class="pl-grid">${list.map(m=>{
      const yt=m.streams?.find(s=>s.type==='YOUTUBE'&&/^[\w-]{11}$/.test(s.url));
      const done=m.status==='FINISHED',now=m.status==='LIVE';
      return `<article class="ct-panel pl-match"><div class="ct-row"><span class="ct-kicker">${m.star?'★ ':''}${LEAGUES[m.lg].short}</span><b>${done?'Končano':now?'V živo':uraTekme(m.dateTime)||'Ura še ni objavljena'}</b></div>
        <a href="#/${m.lg}/tekma/${m.id}${_currentSeason===SEASON_ID?'':'?s='+_currentSeason}">${teams(m).map((t,i)=>`<span>${esc(t)}<b>${done||now?esc(i?m.secondTeamScore:m.firstTeamScore):'–'}</b></span>`).join('')}</a>${clock(m)}
        <div class="ct-row"><small>${esc(m.sportHallName||'Dvorana še ni znana')}</small>${yt?`<a class="ct-btn" target="_blank" rel="noopener" href="https://youtu.be/${yt.url}">▶ ${done?'Posnetek':'Prenos'}</a>`:''}</div></article>`;
    }).join('')||'<p class="ct-meta">Za izbrani dan in filtre ni tekem.</p>'}</div>`;
  }
  function load(){
    return loader??=new Promise((resolve,reject)=>{
      const s=document.createElement('script');s.src='assets/analize.js';s.onload=resolve;s.onerror=()=>{loader=null;reject(Error('analize'))};document.head.appendChild(s);
    });
  }
  async function show(t){
    prepare();
    if(t==='dan')return schedule();
    if(!links[t]&&t!=='social')return;
    const k=key(),root=el('pl-'+t);
    root.innerHTML='<p class="ct-meta">Pripravljam podatke …</p>';
    try{await Promise.all([load(),_routeWaitData()]);if(active(t)&&key()===k){await Analize.render(t,typeof panel==='string'?panel:'');panel=''}}
    catch(e){console.warn('Analize',e);root.innerHTML=`<button class="ct-btn" onclick="Portal.show('${t}')">Podatki niso dosegljivi · poskusi znova</button>`}
  }
  function scout(t){panel=t;showTab('skavt')}
  function date(d){chosen=d;daySid=_currentSeason;showTab('dan')}
  let start;
  document.addEventListener('touchstart',e=>{
    start=null;
    if(e.touches.length!==1||!e.target.closest('.tab.active')||e.target.closest('input,select,button,canvas,svg,a,#sk-round,#mt-rd-wrap,[role=slider]'))return;
    for(let n=e.target;n&&n!==document.body;n=n.parentElement)if(n.scrollWidth>n.clientWidth+3&&/auto|scroll/.test(getComputedStyle(n).overflowX))return;
    const p=e.touches[0];if(p.clientX>28&&innerWidth-p.clientX>28)start=[p.clientX,p.clientY];
  },{passive:true});
  document.addEventListener('touchend',e=>{
    if(!start)return;
    const [x,y]=start;start=null;
    const p=e.changedTouches[0],dx=p.clientX-x;
    if(e.touches.length||Math.abs(dx)<82||Math.abs(dx)<2.4*Math.abs(p.clientY-y))return;
    const tabs=['pregled','tekme','dan','lestvica','simulator','liga','forma','skavt','utrinki'],i=tabs.indexOf(document.body.dataset.view);
    if(i>=0&&tabs[i+Math.sign(-dx)])showTab(tabs[i+Math.sign(-dx)]);
  },{passive:true});
  setInterval(()=>{if(!document.hidden&&active('dan')&&daySid===SEASON_ID)schedule(true)},180000);
  compact();
  return {quick,show,team,scout,date,compact,fix,jersey,prepare,copy,share,clock,update,schedule,set,watched:()=>active('dan')&&daySid===SEASON_ID?dayGames:[]};
})();
