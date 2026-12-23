// Imena in čas iz FIBA, število iz ekipnega zapisnika KZS. Brez pripisa posameznemu sodniku.
const Tehnicne=(()=>{
  const el=id=>document.getElementById(id),esc=Court.esc;
  const kinds={technical:'Igralec',coachTechnical:'Trener',benchTechnical:'Klop',technicalOther:'Drugo'};
  const labels={technical:'Igralci',coachTechnical:'Trenerji',benchTechnical:'Klop',technicalOther:'Drugo'};
  const modes={events:'Dogodki',people:'Prejemniki',refs:'Trojke',clubs:'Klubi'};
  const norm=s=>String(s||'').trim().toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'').replaceAll('đ','d').replace(/\s+/g,' ');
  const club=t=>normalizeTeamName(t).trim();
  const crew=g=>g.refs.filter(Boolean).slice().sort((a,b)=>a.localeCompare(b,'sl')).join(' · ');
  const date=new Intl.DateTimeFormat('sl-SI',{day:'numeric',month:'numeric',year:'numeric',timeZone:'Europe/Ljubljana'});
  const selected=()=>el('tab-tehnicne').classList.contains('active');
  let data,serial=0,next='',state;
  const perPage=10;
  function button(type='',id='',title='Tehnične napake'){
    if(currentLeague==='liga3'&&type)return '';
    return `<button type="button" class="ct-btn tf-open" data-kind="${esc(type)}" data-id="${esc(id)}" onclick="Tehnicne.open(this)">${esc(title)} ↗</button>`;
  }
  function open(b){
    const {kind,id}=b.dataset;
    route(kind?new URLSearchParams({[kind]:id}).toString():'');
  }
  function route(arg){
    next=arg||'';
    showTab('tehnicne');
  }
  function params(){
    const out=new URLSearchParams();
    if(state.both)out.set('lige','obe');
    if(state.mode!=='events')out.set('pogled',state.mode);
    if(state.scope)out.set(state.scope,state.value);
    if(state.kind)out.set('vrsta',state.kind);
    if(state.page&&!state.q)out.set('stran',state.page+1);
    // Prosto vnesenega besedila ne dodajamo v URL.
    return out.toString()==='lige=obe'?'vse':out.toString();
  }
  function parse(arg){
    const p=new URLSearchParams(arg);
    const scope=['igralec','ekipa','sodnik','tekma'].find(k=>p.get(k));
    return {both:p.get('lige')==='obe'||arg==='vse',mode:Object.hasOwn(modes,p.get('pogled'))?p.get('pogled'):'events',
      scope,value:scope?p.get(scope):'',page:Math.max(0,parseInt(p.get('stran'),10)-1||0),
      kind:Object.hasOwn(kinds,p.get('vrsta'))?p.get('vrsta'):'',q:''};
  }
  async function change(method,v){
    const keep=selected(),arg=keep&&state?params():'';
    if(method==='league')await switchLeague(v);else await switchSeason(+v);
    if(keep){
      const p=new URLSearchParams(arg==='vse'?'lige=obe':arg);
      if(method==='league')for(const k of ['lige','igralec','ekipa','tekma','sodnik'])p.delete(k);
      if(method==='season')p.delete('tekma');
      p.delete('stran');
      route(p.toString());
    }
  }
  function filter(key,v){
    state[key]=v;
    if(key!=='page')state.page=0;
    if(key==='scope'){state.value='';state.q='';el('tf-search').value=''}
    paint();
    if(key==='page')el('tf-toolbar').scrollIntoView({block:'start'});
  }
  async function show(retry=false){
    const token=++serial,sid=_currentSeason,root=el('tf-root');
    if(!retry){state=parse(next);next=''}
    if(currentLeague==='liga3'&&!state.both){
      root.innerHTML=`<section class="ct-panel"><h2>3. SKL</h2><p>V zapisnikih 3. SKL tehnične napake niso označene posebej. Števila in prejemnikov zato ne moremo prikazati.</p><button class="ct-btn" onclick="Tehnicne.route('vse')">Poglej 1. in 2. SKL →</button></section>`;
      return;
    }
    root.innerHTML='<p class="ct-meta" role="status">Nalagam zapisnike …</p>';
    try{
      const response=await fetch(GITHUB_RAW+'/tehnicne_s'+sid+'.json',{cache:'no-cache'});
      if(!response.ok)throw Error('HTTP '+response.status);
      const payload=await response.json();
      if(payload.season!==sid||!Array.isArray(payload.games))throw Error('Sezona');
      if(!selected()||token!==serial||sid!==_currentSeason)return;
      data=payload;
      root.innerHTML=`<section class="ct-panel tf-summary" id="tf-summary" aria-live="polite"></section>
        <div class="tf-toolbar" id="tf-toolbar">
          <div class="tf-views" aria-label="Razvrstitev" role="group">${Object.entries(modes).map(([v,t])=>`<button data-mode="${v}" onclick="Tehnicne.filter('mode',this.dataset.mode)">${t}</button>`).join('')}</div>
          <div class="tf-fields"><input type="search" aria-label="Poišči prejemnika, klub ali sodnika" placeholder="Prejemnik, klub ali sodnik" id="tf-search" oninput="Tehnicne.filter('q',this.value)">
          <select id="tf-kind" aria-label="Vrsta tehnične napake" onchange="Tehnicne.filter('kind',this.value)"><option value="">Vse vrste</option>
          ${Object.entries(labels).filter(([k])=>k!=='technicalOther'||data.games.some(g=>g.events.some(e=>e.kind===k))).map(([k,v])=>`<option value="${k}">${v}</option>`).join('')}</select></div>
        </div><div id="tf-scope"></div>
        <div class="tf-note">Pri vsaki tekmi je navedena sodniška zasedba. Zapisnik ne pove, kdo od sodnikov je dosodil napako.</div>
        <div id="tf-list" class="ct-panel"></div><div class="tf-pager" id="tf-pager"></div>
        <details class="ct-panel tf-method"><summary>Kako berem podatke?</summary>
          <p>Število tehničnih napak za vsako ekipo in vrsto povzema zapisnik KZS. Čas in rezultat ob dogodku sta iz FIBA LiveStats. Ura kaže preostanek četrtine ali podaljška, rezultat je prikazan v vrstnem redu domači – gostje.</p>
          <p>Pri napaki trenerja je navedeno ime glavnega trenerja iz zapisnika tiste tekme. Napaka klopi pripada ekipi. Če dogodek ni razviden, ga štejemo brez ugibanja o imenu ali času.</p>
          <p>Trojke združujemo ne glede na vrstni red imen. Pri klubih štejemo njihove prejete tehnične napake. Delež tekem primerja tekme z izbranimi dogodki z vsemi tekmami te zasedbe ali kluba v izbranih ligah.</p>
          <p>Vir podatkov za 3. SKL ne vsebuje ločenih tehničnih napak.</p></details>`;
      paint();
    }catch(e){
      if(token===serial)root.innerHTML='<p role="status">Pregleda za to sezono ni bilo mogoče naložiti.</p><button class="ct-btn" onclick="Tehnicne.show(true)">Poskusi znova</button>';
      console.warn('Tehnične napake',e);
    }
  }
  function matchesScope(x){
    switch(state.scope){
      case 'igralec':return x.e.pid!=null&&String(x.e.pid)===state.value;
      case 'ekipa':return club(x.team)===club(state.value);
      case 'sodnik':return x.g.refs.some(n=>n&&norm(n)===norm(state.value));
      case 'tekma':return String(x.g.id)===state.value;
      default:return true;
    }
  }
  function link(g,kind,arg,text){
    const season=_currentSeason===SEASON_ID?'':'?s='+_currentSeason;
    return `<a href="#/liga${g.lg}/${kind}/${encodeURIComponent(arg)}${season}">${esc(text)}</a>`;
  }
  function entry({g,e,team,name}){
    const at=e.clock?(e.ot?'Podaljšek '+e.period:e.period+'. četrtina')+' · '+e.clock:'Le seštevek KZS';
    const phase=g.phase==='Redni del'?g.round+'. kolo':g.phase;
    const person=e.pid?link(g,'igralec',e.pid,name):esc(name);
    return `<article class="tf-event">
      <div class="tf-who"><span class="tf-category tf-${e.kind}">${kinds[e.kind]}</span>
      <strong>${person}</strong>${e.kind==='benchTechnical'?'':`<small>${esc(team)}</small>`}</div>
      <div class="tf-game"><small>${date.format(new Date(g.date))} · ${g.lg}. SKL · ${esc(phase)}</small>
        <strong>${link(g,'tekma',g.id,g.teams.join(' – '))} ↗</strong>
        <small>${esc(at)} ${e.score?`<b>${e.score.join(' : ')}</b>`:''}</small></div>
      <div class="tf-refs"><small>${g.refs.filter(Boolean).length===3?'Sodniška trojka':'Sodniška zasedba'}</small>
        <span>${esc(g.refs.filter(Boolean).join(' · ')||'Podatek ni objavljen')}</span>
        ${/^\d+$/.test(g.revision?.[0])?`<a class="tf-source" href="https://fibalivestats.dcd.shared.geniussports.com/u/KZS/${g.revision[0]}/" target="_blank" rel="noopener noreferrer">FIBA LiveStats ↗</a>`:''}</div>
      </article>`;
  }
  const gameCount=list=>new Set(list.map(x=>x.g.id)).size;
  function groupRows(rows,games){
    const by=state.mode,groups=new Map();
    for(const x of rows){
      const {e,g,name,team}=x;
      let key,label;
      if(by==='refs'){
        label=crew(g)||'Neznana zasedba';key=g.refs.every(Boolean)?label:'game'+g.id;
      }else if(by==='clubs'){label=team;key=club(team)}
      else{
        label=e.kind==='benchTechnical'?'Klop · '+team:e.name?name:name+' · '+team;
        key=e.kind+'-'+(e.pid??norm(label));
      }
      if(!groups.has(key))groups.set(key,{label,list:[],key});
      groups.get(key).list.push(x);
    }
    const sorted=[...groups.values()].sort((a,b)=>b.list.length-a.list.length||a.label.localeCompare(b.label,'sl'));
    const max=sorted[0]?.list.length||1;
    return sorted.map(({label,list,key})=>{
      const ref=by==='refs',person=by==='people';
      const total=person?0:games.filter(g=>ref?(g.refs.every(Boolean)?crew(g):'game'+g.id)===key:g.teams.some(t=>club(t)===key)).length;
      const sub=person?[kinds[list[0].e.kind],...new Set(list.map(x=>x.team))].join(' · '):'Tekme z dogodki · '+gameCount(list)+' od '+total;
      return `<details class="tf-group"><summary><span class="tf-place"><strong>${esc(label)}</strong><small>${esc(sub)}</small></span>
      <span class="tf-meter"><i style="width:${100*list.length/max}%"></i></span><b>${list.length}</b></summary>
      <div>${list.map(entry).join('')}</div></details>`;
    });
  }
  function paint(){
    const {scope,value,kind,mode,both}=state;
    const games=data.games.filter(g=>both||'liga'+g.lg===currentLeague);
    const unavailable=data.skipped.reduce((s,n,i)=>s+(both||currentLeague==='liga'+(i+1)?n:0),0);
    const scoped=games.flatMap(g=>g.events.map(e=>{
      const team=g.teams[e.side];
      const name=e.kind==='benchTechnical'?team:e.name||(e.kind==='technical'?'Igralec brez imena':e.kind==='coachTechnical'?'Trener brez imena':'Neznani prejemnik');
      return {g,e,team,name};
    })).filter(matchesScope);
    const q=norm(state.q);
    const rows=scoped.filter(({e,name,team,g})=>(!kind||e.kind===kind)&&(!q||norm([name,team,...g.refs].join(' ')).includes(q)));
    const counts=Object.entries(labels).map(([key,title])=>({key,title,n:rows.filter(x=>x.e.kind===key).length})).filter(x=>x.n||x.key!=='technicalOther');
    const leagues=both?'1. in 2. SKL':currentLeague==='liga1'?'Liga OTP banka':'2. SKL';
    const relevant=games.filter(g=>scope==='sodnik'?g.refs.some(n=>norm(n)===norm(value)):scope==='ekipa'?g.teams.some(t=>club(t)===club(value)):scope==='tekma'?String(g.id)===value:true);
    el('tf-summary').innerHTML=`<div class="tf-line"><small>${leagues} · ${esc(seasonLabel())}</small>
      ${currentLeague!=='liga3'?`<button class="ct-btn" aria-pressed="${both}" onclick="Tehnicne.filter('both',${!both})">${both?'Samo '+currentLeague.at(-1)+'. SKL':'Obe ligi'}</button>`:''}</div>
      <div class="tf-total"><div>
      <div><b>${rows.length}</b> <span>tehničn${sklon(rows.length%100,['a napaka','i napaki','e napake','ih napak'])}</span></div>
      <small>Tekme z dogodki · ${gameCount(rows)}${scope==='igralec'?'':' od '+relevant.length}</small></div>
      <div class="tf-split"><div class="tf-strip" aria-hidden="true">${counts.filter(x=>x.n).map(x=>`<i class="tf-${x.key}" style="flex:${x.n}"></i>`).join('')}</div>
      <div class="tf-labels">${counts.map(x=>`<span class="tf-${x.key}">${x.title} <b>${x.n}</b></span>`).join('')}</div></div></div>
      ${unavailable?`<p>Izpuščene tekme brez ekipnega seštevka · ${unavailable}</p>`:''}`;
    el('tf-kind').value=kind;
    document.querySelectorAll('#tf-toolbar [data-mode]').forEach(b=>b.setAttribute('aria-pressed',mode===b.dataset.mode));
    const first=scoped[0],player=scope==='igralec'&&Court.player(+value);
    const title=scope==='igralec'?(first?.name||player?.[F.name]||'Igralec'):scope==='tekma'?(relevant[0]?.teams.join(' – ')||'Tekma'):scope==='sodnik'?'Na tekmah sodnika · '+value:value;
    el('tf-scope').innerHTML=scope?`<button class="ct-btn" onclick="Tehnicne.filter('scope','')" aria-label="Odstrani filter">${esc(title)} ×</button>`:'';
    const list=mode==='events'?rows.map(entry):groupRows(rows,games);
    const pages=Math.max(1,Math.ceil(list.length/perPage));
    state.page=Math.min(pages-1,state.page);
    const start=state.page*perPage;
    el('tf-list').innerHTML=list.slice(start,start+perPage).join('')||'<p class="ct-meta">Za izbrani pregled ni zabeleženih dogodkov.</p>';
    el('tf-pager').innerHTML=pages>1?`<button class="ct-btn" ${state.page===0?'disabled':''} onclick="Tehnicne.filter('page',${state.page-1})">‹ Nazaj</button>
      <span>${start+1}–${Math.min(list.length,start+perPage)} od ${list.length}</span>
      <button class="ct-btn" ${state.page===pages-1?'disabled':''} onclick="Tehnicne.filter('page',${state.page+1})">Naprej ›</button>`:'';
    _routeWrite([currentLeague,'tehnicne',params()]);
  }
  function keepForDetail(kind){
    return (kind==='tekma'||kind==='igralec')&&selected()&&state?.both&&data?.season===_currentSeason&&el('tf-list');
  }
  function returnPath(tab){
    return tab==='tehnicne'&&state?[currentLeague,tab,params()]:[currentLeague,tab];
  }
  return {button,open,route,change,filter,show,keepForDetail,returnPath,resume:paint};
})();
