(() => {
  const esc = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  function linkNotes(value) {
    return String(value).split(/((?:https?:\/\/|www\.)[^\s<>"']+)/gi).map((part, index) => {
      if (!(index % 2)) return esc(part);
      const url = part.replace(/[.,;!?)]+$/, '');
      const suffix = part.slice(url.length);
      return `<a href="${esc(/^www\./i.test(url) ? 'https://' + url : url)}" target="_blank" rel="noopener noreferrer">${esc(url)}</a>${esc(suffix)}`;
    }).join('');
  }
  const selected = new Set();
  let loading = false, loadError = false;
  let items = [], timer, mounted = false, listFilter = '', databaseFilter = '', nameSearch = '';
  const reviewCandidates = row => row.candidates.filter(hit => !['Coomer', 'IAFD', 'Babepedia'].includes(hit.source));
  const canReview = row => reviewCandidates(row).length > 0 || row.candidates.some(hit => hit.source === 'Coomer');
  const savedProfiles = row => [row.confirmed, row.library_profile, ...Object.values(row.linked_profiles || {})].filter(Boolean);
  const hasDatabaseLink = row => savedProfiles(row).some(hit =>
    ['TPDB', 'StashDB', 'FansDB', 'JAVStash', 'IAFD'].includes(hit.source) && (hit.id || hit.url));
  const searchKey = value => String(value || '').normalize('NFKD').replace(/[\u0300-\u036f]/g, '').toLocaleLowerCase().replace(/[^\p{L}\p{N}]+/gu, ' ').trim();
  function matchesNameSearch(row) {
    const query = searchKey(nameSearch);
    if (!query) return true;
    const names = [row.name, ...(row.aliases || [])];
    savedProfiles(row).forEach(hit => names.push(hit.name, ...(Array.isArray(hit.aliases) ? hit.aliases : [])));
    return names.some(name => searchKey(name).includes(query));
  }
  function visibleRow(row) {
    const matches = reviewCandidates(row);
    return matchesNameSearch(row) &&
      (!databaseFilter || [...row.candidates, ...savedProfiles(row)].some(hit => hit.source === databaseFilter)) &&
      (!listFilter || (listFilter === 'review' && !row.confirmed && matches.length > 0) ||
       (listFilter === 'confirmed' && !!row.confirmed) ||
       (listFilter === 'library' && !!row.in_library) ||
       (listFilter === 'no-links' && !hasDatabaseLink(row)) ||
       (listFilter === 'unmatched' && status(row) === 'No matches') ||
       (listFilter === 'failed' && status(row) === 'Search failed') ||
       (listFilter === 'searching' && status(row) === 'Searching'));
  }
  const host = () => document.getElementById('performerWatchlist');
  async function api(path='', method='GET', body) {
    const response = await fetch('/api/performer-watchlist'+path, {method,signal:AbortSignal.timeout(30000),headers:{'Content-Type':'application/json'},body:body ? JSON.stringify(body):undefined});
    const result = await response.json();
    if (!response.ok) {
      if (response.status === 409 && result.detail?.name_conflict && !body?.confirm_same_name && await window.tsConfirm(result.detail.message, {title:'Name already in library',confirm:'Add different performer'})) {
        return api(path, method, {...body, confirm_same_name:true});
      }
      throw Error(result.detail?.message || result.detail || result.error || ('Watchlist request failed (HTTP ' + response.status + ')'));
    }
    return result;
  }
  function sourceUrl(hit) {
    if (hit.source === 'Coomer' && /^https:\/\/coomer\.st\//i.test(hit.url || '')) return hit.url.replace(/^https:\/\/coomer\.st/i, 'https://site1.coomer.com.co');
    if (['Coomer','IAFD'].includes(hit.source) && /^https?:\/\//i.test(hit.url || '')) return hit.url;
    const bases={TPDB:'https://theporndb.net/performers/',StashDB:'https://stashdb.org/performers/',FansDB:'https://fansdb.cc/performers/',JAVStash:'https://javstash.org/performers/'};
    return (bases[hit.source] || '') + encodeURIComponent(hit.id);
  }
  function profile(hit) {
    const fields = {TPDB:'tpdbId',StashDB:'stashId',FansDB:'fansdbId',JAVStash:'javstashId'};
    window.tsGotoEntity({kind:'performer',name:hit.name,[fields[hit.source]]:hit.id});
  }
  function status(row) {
    if(row.in_library) return 'In library';
    if(row.confirmed) return 'Matched';
    if(row.monitored === 0) return 'Not monitored';
    if(row.checking || !row.checked_at) return 'Searching';
    if(reviewCandidates(row).length) return 'Needs review';
    if(Object.values(row.checks || {}).some(s => !['Checked','Not configured'].includes(s))) return 'Search failed';
    if(!Object.values(row.checks || {}).includes('Checked')) return 'Search unavailable';
    return 'No matches';
  }

  const sourceLogos = {TPDB:'tpdb', StashDB:'stashdb', FansDB:'fansdb', JAVStash:'javstash', Coomer:'coomer', IAFD:'iafd'};
  const libraryBadge = '<img class="watch-library-logo" src="/static/img/logo.webp" alt="In library" title="Already in your Top-Shelf library">';
  function checkSummary(row) {
    const label = status(row);
    const state = status(row) === 'Search failed' ? 'error' : row.in_library || row.confirmed ? 'identified' : row.monitored !== 0 && (row.checking || !row.checked_at) ? 'checking' : reviewCandidates(row).length ? 'review' : 'quiet';
    const icons = {error:'fa-triangle-exclamation', identified:'fa-check', checking:'fa-circle-notch fa-spin', review:'fa-user-check', quiet:'fa-magnifying-glass'};
    const databases = Object.entries(sourceLogos).map(([source, logo]) => {
      const linked = row.linked_profiles?.[source] || (row.confirmed?.source === source ? row.confirmed : null);
      const result = linked ? 'Checked' : row.checks[source];
      const pending = !['Checked','Not configured'].includes(result) && row.monitored !== 0 && !linked && !row.confirmed && (!!row.checking || !row.checked_at);
      const tone = row.confirmed ? (result === 'Checked' ? 'ok' : 'off') : pending ? 'pending' : result === 'Checked' ? 'ok' : result === 'Not configured' ? 'off' : 'error';
      const icon = {pending:'fa-clock',ok:'fa-check',off:'fa-minus',error:'fa-triangle-exclamation'}[tone];
      const count = row.candidates.filter(hit => hit.source === source).length;
      const resultLabel = result === 'Checked' ? '✓' : (result || 'Not checked');
      const detail = row.confirmed ? 'Performer identified; further checks stopped' : pending ? 'Check pending; previous result: ' + resultLabel : resultLabel;
      const locked = !!linked || !!row.confirmed;
      const tooltip = `${source}: ${linked ? 'Matched — open linked profile' : row.confirmed ? 'Unmatched — further checks stopped' : detail}${!locked && count ? ` · ${count} candidate${count === 1 ? '' : 's'}` : ''}`;
      return `<${linked ? 'a' : 'span'} ${linked ? `href="${esc(sourceUrl(linked))}" target="_blank" rel="noopener noreferrer"` : ''} class="watch-db watch-db--${tone}" title="${esc(tooltip)}" aria-label="${esc(tooltip)}" tabindex="0"><img src="/static/logos/${logo}.webp" alt="${esc(source)}">${locked ? '<span aria-hidden="true"></span>' : `<i class="fa-solid ${icon}" aria-hidden="true"></i>`}<span class="watch-db-count">${locked ? `<i class="fa-solid fa-lock watch-db-lock${linked ? ' watch-db-lock--matched' : ''}" aria-hidden="true"></i>` : String(Math.min(count, 99)).padStart(2, '0')}</span></${linked ? 'a' : 'span'}>`;
    }).join('');
    return { databases, heading: `<div class="watch-check-heading"><span class="watch-state watch-state--${state}">${state === "checking" ? '<span class="loader loader--message" aria-hidden="true"></span>' : `<i class="fa-solid ${icons[state]}" aria-hidden="true"></i>`}${label}</span></div>`, checkedAt: `<span class="watch-checked-at">${row.checked_at ? '<i class="fa-regular fa-clock" aria-hidden="true"></i> ' + esc(new Date(row.checked_at*1000).toLocaleString(undefined,{day:'numeric',month:'short',hour:'2-digit',minute:'2-digit'})) : 'Awaiting first check'}</span>` };
  }
  async function load() {
    if(!host() || host().hidden || loading) return;
    loading = true;
    try {
      items = (await api()).items;
      loadError = false;
      if (host()) render();
    } catch(e) {
      if (!loadError) window.toast?.((e.name === 'TimeoutError' ? 'Watchlist request timed out' : e.message) + '. Click to retry.',
        {kind:'error',timeout:60000,action:{label:'Retry',callback:()=>{loadError=false;load();}}});
      loadError = true;
    } finally { loading = false; }
  }
  function updateSelectionControls() {
    host().querySelectorAll('[data-bulk]').forEach(button => button.disabled = !selected.size);
  }

  function selectVisible(checked) {
    if (!checked) selected.clear();
    host().querySelectorAll('.watch-list [data-select]').forEach(input => {
      input.checked = checked;
      if (checked) selected.add(+input.dataset.select);
    });
    updateSelectionControls();
  }

  const pageSize = 24;
  let page = 1;
  function showPage(next) {
    page = next;
    render();
    const scroll = host().closest('.fav-scroll');
    if (scroll) scroll.scrollTop = 0;
  }

  let backdropResize;
  function render() {
      backdropResize?.disconnect();
      const filtered = items.filter(visibleRow);
      const pages = Math.max(1, Math.ceil(filtered.length / pageSize));
      page = Math.max(1, Math.min(page, pages));
      const shown = filtered.slice((page - 1) * pageSize, page * pageSize);
      const pager = host().querySelector('.fav-pager');
      pager.style.display = pages > 1 ? 'flex' : 'none';
      pager.querySelector('.fav-pager-state').textContent = 'Page ' + page + ' / ' + pages;
      const start = (page - 1) * pageSize;
      pager.querySelector('.fav-pager-meta').textContent = (start + 1) + '–' + (start + shown.length) + ' of ' + filtered.length;
      const destinations = {first:1, prev:page - 1, next:page + 1, last:pages};
      pager.querySelectorAll('[data-page]').forEach(button => {
        const destination = destinations[button.dataset.page];
        button.disabled = destination === page || destination < 1 || destination > pages;
        button.onclick = () => showPage(destination);
      });
      for (const id of selected) if (!items.some(row => row.id === id)) selected.delete(id);
      updateSelectionControls();
      host().querySelector('.watch-status').textContent = '';
      host().querySelectorAll('[data-list-filter]').forEach(input => { input.checked = input.value === listFilter; });
      host().querySelectorAll('[data-db-filter]').forEach(button => button.setAttribute('aria-pressed', String(button.dataset.dbFilter === databaseFilter)));
      host().querySelector('.watch-list').innerHTML = shown.length ? shown.map(row => {
        const {heading, checkedAt, databases} = checkSummary(row);
        return `<article class="watch-row${row.confirmed ? ' watch-row--identified' : reviewCandidates(row).length ? ' watch-row--review' : ''}">
        <canvas class="watch-backdrop" aria-hidden="true"></canvas>
        <div class="watch-identity"><input type="checkbox" data-select="${row.id}" aria-label="Select ${esc(row.name)}" ${selected.has(row.id)?'checked':''}><span class="watch-avatar${row.confirmed ? ' watch-avatar--confirmed' : ''}" role="button" tabindex="0" data-photo-preview title="Enlarge profile picture" aria-label="Enlarge profile picture"><img src="${esc(row.profile_image || '/static/img/profile.webp?v=6bb843281a1f')}" alt="" loading="lazy" onerror="this.onerror=null;this.src='/static/img/profile.webp?v=6bb843281a1f'"></span>${heading}<div class="watch-name">${row.aliases?.length ? `<small>${esc(row.aliases.join(', '))}</small>`:''}${row.notes ? `<small>${linkNotes(row.notes)}</small>`:''}</div></div>
        <div class="watch-card-top"><div class="watch-name"><div class="watch-name-heading"><strong>${row.source_url ? `<a class="watch-name-link" href="${esc(row.source_url)}" target="_blank" rel="noopener noreferrer" title="Open source link">${esc(row.name)}</a>` : esc(row.name)}</strong></div></div>${checkedAt}</div>
        <div class="watch-checks"><div class="watch-databases">${databases}</div></div>
        <div class="watch-actions">${row.confirmed || row.library_profile ? `<button data-action="profile" data-id="${row.id}" title="${row.in_library?'Open profile':'Add to library'}" aria-label="${row.in_library?'Open profile':'Add to library'}"><i class="fa-solid ${row.in_library?'fa-arrow-up-right-from-square':'fa-circle-plus'}" aria-hidden="true"></i></button>` : canReview(row) ? `<button data-action="review" data-id="${row.id}" title="Review matches" aria-label="Review matches"><i class="fa-solid fa-angles-right" aria-hidden="true"></i></button>` : `<button data-action="check" data-id="${row.id}" title="${status(row)==='Search failed'?'Retry failed sources':'Check'}" aria-label="${status(row)==='Search failed'?'Retry failed sources':'Check'}" ${row.checking || row.monitored === 0?'disabled':''}><i class="fa-solid fa-rotate" aria-hidden="true"></i></button>`}<button data-action="monitor" data-id="${row.id}" title="${row.monitored===0?'Monitor':'Stop monitoring'}" aria-label="${row.monitored===0?'Monitor':'Stop monitoring'}"><i class="fa-solid ${row.monitored===0?'fa-eye-slash':'fa-eye'}"></i></button><button data-action="edit" data-id="${row.id}" title="Edit entry" aria-label="Edit entry"><i class="fa-solid fa-pen"></i></button><button data-action="delete" data-id="${row.id}" title="Remove from watchlist" aria-label="Remove from watchlist"><i class="fa-solid fa-xmark"></i></button></div>
        </article>`;
      }).join('') : '<div class="watch-empty"><i class="fa-solid fa-eye" aria-hidden="true"></i><strong>Keep an eye out</strong><p>Use Add performer to save a name. We’ll check the databases for you.</p></div>';
      backdropResize ??= new ResizeObserver(entries => {
        for (const {target} of entries) {
          const img = target.querySelector('.watch-avatar img');
          const draw = () => window.drawVhsBackdrop(target, img, target.querySelector('canvas.watch-backdrop'));
          img.onload = draw;
          draw();
        }
      });
      host().querySelectorAll('.watch-row').forEach(card => backdropResize.observe(card));
      if (items.length && !shown.length) host().querySelector('.watch-list').innerHTML = '<div class="watch-empty">No entries match these filters.</div>';
  }
  function editDetails(row) {
    const fields = [
      ['gender','Gender'],['birthdate','Date of birth','date'],['death_date','Date of death','date'],
      ['country','Country'],['ethnicity','Ethnicity'],['hair_color','Hair colour'],['eye_color','Eye colour'],
      ['height','Height (cm)'],['weight','Weight (kg)'],['measurements','Measurements'],
      ['career_start_year','Career start year'],['career_end_year','Career end year'],
      ['tattoos','Tattoos'],['piercings','Piercings'],['biography','Biography','textarea'],
      ['image_url','Photo URL','url'],['urls','Profile links — one URL per line','textarea'],
      ['evidence','Sources / evidence for these details','textarea']
    ];
    const dialog = document.createElement('dialog');
    dialog.className = 'watch-review watch-editor';
    const countries = Object.values(window.COUNTRY_FLAG_LOOKUP || {});
    const choices = {
      gender:['Female','Male','Transgender Female','Transgender Male','Non-binary','Intersex','Other'],
      country:[...new Set(countries.map(v=>v.code.toUpperCase()))].sort((a,b)=>countryLabel(a).localeCompare(countryLabel(b))),
      ethnicity:['Asian','Black','Caucasian','Hispanic','Indian','Middle Eastern','Mixed','Native American','Pacific Islander','Other'],
      hair_color:['Black','Brown','Blonde','Red','Auburn','Grey','White','Bald','Other'],
      eye_color:['Brown','Blue','Green','Hazel','Grey','Amber','Other']
    };
    function countryLabel(value) {return window.COUNTRY_FLAG_LOOKUP?.[value.toLowerCase()]?.name || value;}
    const input = (key,label,value,type='text',detail=false) => {
      let control;
      if (choices[key]) {
        const values=[...new Set([value,...choices[key]].filter(Boolean))];
        control=`<select name="${key}" data-detail><option value="">Not set</option>${values.map(v=>`<option value="${esc(v)}" ${v===value?'selected':''}>${esc(key==='country'?countryLabel(v):v)}</option>`).join('')}</select>`;
      } else if(type==='textarea') control=`<textarea name="${key}" rows="3" ${detail?'data-detail':''}>${esc(value)}</textarea>`;
      else control=`<input name="${key}" type="${type}" value="${esc(value)}" ${detail?'data-detail':''} ${key==='name'?'required maxlength="150"':''}>`;
      return `<label class="watch-field${type==='textarea'?' watch-editor-wide':''}"><span>${label}</span>${control}</label>`;
    };
    dialog.innerHTML = `<form><header><h2>Edit ${esc(row.name)}</h2><button type="button" data-close aria-label="Close">×</button></header><div class="watch-editor-fields">${input('name','Name / alias',row.name)}${input('aliases','Other aliases, comma separated',(row.aliases||[]).join(', '))}${input('source_url','Source link',row.source_url,'url')}${input('notes','Notes',row.notes)}${fields.map(([key,label,type])=>input(key,label,row.details?.[key]||'',type,true)).join('')}</div><footer><span role="status" aria-live="polite"></span><button type="submit" title="Save details" aria-label="Save details"><i class="fa-solid fa-floppy-disk" aria-hidden="true"></i></button></footer></form>`;
    dialog.querySelector('[data-close]').onclick=()=>dialog.close();
    dialog.addEventListener('close',()=>dialog.remove(),{once:true});
    dialog.querySelector('form').onsubmit=async event=>{
      event.preventDefault();
      const form=event.currentTarget, button=form.querySelector('[type=submit]');
      const values=Object.fromEntries(new FormData(form));
      const details=Object.fromEntries(fields.map(([key])=>[key,values[key]]));
      button.disabled=true;
      try {
        await api('/'+row.id,'PUT',{name:values.name,aliases:values.aliases.split(',').map(v=>v.trim()).filter(Boolean),source_url:values.source_url,notes:values.notes,details});
        dialog.close();await load();
      } catch(e){form.querySelector('[role=status]').textContent=e.message;button.disabled=false;}
    };
    document.body.appendChild(dialog);dialog.showModal();
    const form=dialog.querySelector('form');
    const statusEl=form.querySelector('[role=status]');
    const actions=document.createElement('div');actions.className='watch-submit-actions';
    actions.innerHTML=`<select data-destination aria-label="Library destination"><option value="">Choose library directory…</option></select><span data-submit-options hidden><button type="button" disabled title="StashDB submission disabled" aria-label="StashDB submission disabled"><img src="/static/logos/stashdb.webp" alt="StashDB"></button>${['FansDB','JAVStash'].filter(source=>!new Set([...(row.origin_sources||[]),row.confirmed?.source]).has(source)).map(source=>`<button type="button" data-submit-db="${source}" title="Submit draft to ${source} and add to library" aria-label="Submit draft to ${source} and add to library"><img src="/static/logos/${sourceLogos[source]}.webp" alt="${source}"></button>`).join('')}</span>`;
    form.querySelector('footer').appendChild(actions);
    const eligible=()=>['image_url','gender','evidence'].every(key=>form.elements[key].value.trim()) && !!(form.elements.urls.value.trim()||form.elements.source_url.value.trim());
    const updateOptions=()=>{actions.querySelector('[data-submit-options]').hidden=!eligible();};
    form.addEventListener('input',updateOptions);updateOptions();
    fetch('/api/metadata/dirs?kind=performer').then(r=>{if(!r.ok)throw Error('Could not load library directories');return r.json();}).then(data=>{
      actions.querySelector('select').innerHTML='<option value="">Choose library directory…</option>'+(data.dirs||[]).map(d=>`<option value="${esc(d.path)}">${esc(d.label)}</option>`).join('');
    }).catch(e=>statusEl.textContent=e.message);
    actions.addEventListener('click',async event=>{
      const button=event.target.closest('[data-submit-db]');if(!button)return;
      if(!form.reportValidity())return;
      const destination=actions.querySelector('select').value;
      if(!destination){statusEl.textContent='Choose a library directory first.';return;}
      const values=Object.fromEntries(new FormData(form));
      const details=Object.fromEntries(fields.map(([key])=>[key,values[key]]));
      const buttons=Array.from(form.querySelectorAll('button'));buttons.forEach(b=>b.disabled=true);
      try {
        await api('/'+row.id,'PUT',{name:values.name,aliases:values.aliases.split(',').map(v=>v.trim()).filter(Boolean),source_url:values.source_url,notes:values.notes,details});
        const result=await api('/'+row.id+'/submit','POST',{source:button.dataset.submitDb,dest_dir:destination});
        statusEl.textContent=`Added to library. ${button.dataset.submitDb} draft ${result.id} submitted for review.`;
        await load();
      } catch(e){statusEl.textContent=e.message;}
      finally {buttons.forEach(b=>b.disabled=false);actions.querySelector('button:not([data-submit-db])').disabled=true;}
    });
    if(row.confirmed || Object.keys(row.linked_profiles||{}).length){
      statusEl.innerHTML = '<span class="loader loader--message" role="status" aria-label="Loading linked profile details…"></span>';
      const edited=new Set();form.addEventListener('input',event=>edited.add(event.target.name));
      api('/'+row.id+'/details','POST').then(result=>{
        if(!dialog.isConnected)return;
        for(const [key,value] of Object.entries(result.details||{}))if(form.elements[key]&&!edited.has(key)){
          const field=form.elements[key];
          if(field.tagName==='SELECT' && value && !Array.from(field.options).some(option=>option.value===value))field.add(new Option(key==='country'?countryLabel(value):value,value));
          field.value=value;
        }
        statusEl.textContent='';updateOptions();
      }).catch(e=>{statusEl.textContent='Could not import profile details: '+e.message;});
    }
  }
  function review(row) {
    const dialog=document.createElement('dialog');dialog.className='watch-review';
    dialog.innerHTML=`<header><h2>Matches for ${esc(row.name)}</h2><button data-close aria-label="Close">×</button></header><p>Review the profile before confirming. Shared aliases can belong to different people.</p><div class="watch-review-filters"><div class="watch-source-filters" role="group" aria-label="Filter by database"><button type="button" data-source="" aria-pressed="true">All</button>${Object.entries(sourceLogos).map(([source,logo])=>`<button type="button" data-source="${source}" aria-pressed="false" title="${source}" aria-label="${source}" ${row.candidates.some(hit=>hit.source===source)?'':'disabled'}><img src="/static/logos/${logo}.webp" alt="${source}"></button>`).join('')}</div><div class="watch-review-search"><input type="search" data-match-query placeholder="Filter names or aliases…" aria-label="Filter names or aliases"><button type="button" data-photo-filter aria-pressed="false" title="Only candidates with photos" aria-label="Only candidates with photos"><i class="fa-solid fa-image" aria-hidden="true"></i></button><button type="button" data-reset-filters title="Reset filters" aria-label="Reset filters"><i class="fa-solid fa-rotate-left" aria-hidden="true"></i></button></div><span class="watch-match-count" aria-live="polite"></span></div><div class="watch-candidates">${row.candidates.map((hit,i)=>`<article data-candidate="${i}"><img src="${esc(hit.image || '/static/img/profile.webp?v=6bb843281a1f')}" alt="" loading="lazy" onerror="this.onerror=null;this.src='/static/img/profile.webp?v=6bb843281a1f'"><div><strong>${esc(hit.name)}</strong>${hit.in_library ? libraryBadge : ''}<small>${esc((hit.match_reasons || []).join(" · "))}${hit.identity_conflict ? " · Multiple profiles — verify identity" : ""}${hit.name_in_library && !hit.in_library ? " · Name also in library — verify identity" : ""}</small><small>${esc(Array.isArray(hit.aliases)?hit.aliases.join(', '):hit.aliases)}</small><button class="watch-profile-button" data-open="${i}" title="View ${esc(hit.source)} profile" aria-label="View ${esc(hit.source)} profile"><img src="/static/logos/${sourceLogos[hit.source] || 'stashdb'}.webp" alt="${esc(hit.source)}"></button> ${`<button data-confirm="${i}" title="${hit.external_only ? 'Save supplementary link' : 'Confirm performer'}" aria-label="${hit.external_only ? 'Save supplementary link' : 'Confirm performer'}"><i class="fa-solid ${hit.external_only ? 'fa-link' : 'fa-check'}" aria-hidden="true"></i></button>`}</div></article>`).join('')}</div><p class="watch-no-matches" hidden>No candidates match these filters.</p><p role="status"></p>`;
    let selectedSource = '', photosOnly = false;
    const search = dialog.querySelector('[data-match-query]');
    const applyFilters = () => {
      const words = search.value.toLocaleLowerCase().trim().split(/\s+/).filter(Boolean);
      let visible = 0;
      dialog.querySelectorAll('[data-candidate]').forEach(card => {
        const hit = row.candidates[Number(card.dataset.candidate)];
        const text = [hit.name, ...(Array.isArray(hit.aliases) ? hit.aliases : [hit.aliases || ''])].join(' ').toLocaleLowerCase();
        const show = (!selectedSource || hit.source === selectedSource) && (!photosOnly || !!hit.image) && words.every(word => text.includes(word));
        card.hidden = !show;
        if (show) visible++;
      });
      dialog.querySelectorAll('[data-source]').forEach(button => button.setAttribute('aria-pressed',String(button.dataset.source === selectedSource)));
      dialog.querySelector('[data-photo-filter]').setAttribute('aria-pressed',String(photosOnly));
      dialog.querySelector('.watch-match-count').textContent = `${visible} / ${row.candidates.length} matches`;
      dialog.querySelector('.watch-no-matches').hidden = visible > 0;
    };
    search.addEventListener('input',applyFilters);
    dialog.querySelectorAll('[data-source]').forEach(button => button.onclick = () => {selectedSource = button.dataset.source; applyFilters();});
    dialog.querySelector('[data-photo-filter]').onclick = () => {photosOnly = !photosOnly; applyFilters();};
    dialog.querySelector('[data-reset-filters]').onclick = () => {selectedSource = ''; photosOnly = false; search.value = ''; applyFilters();};
    applyFilters();
    document.body.appendChild(dialog);dialog.showModal();
    dialog.querySelector('[data-close]').onclick=()=>dialog.close();
    dialog.addEventListener('close',()=>dialog.remove(),{once:true});
    dialog.addEventListener('click',async event=>{
      const open=event.target.closest('[data-open]');if(open){window.open(sourceUrl(row.candidates[+open.dataset.open]), '_blank', 'noopener,noreferrer');return;}
      const confirm=event.target.closest('[data-confirm]');if(!confirm)return;
      confirm.disabled=true;
      try {await api(`/${row.id}/confirm`,'POST',row.candidates[+confirm.dataset.confirm]);dialog.close();await load();}
      catch(e){dialog.querySelector('[role=status]').textContent=e.message;confirm.disabled=false;}
    });
  }
  function previewPhoto(avatar) {
    const original=avatar.querySelector('img');if(!original)return;
    const picture=document.createElement('img');picture.src=original.currentSrc||original.src;picture.alt='Performer profile';
    const dialog=document.createElement('dialog');dialog.className='watch-photo-dialog';
    const close=document.createElement('button');close.type='button';close.textContent='×';close.setAttribute('aria-label','Close image');close.onclick=()=>dialog.close();
    dialog.append(picture,close);document.body.appendChild(dialog);
    dialog.addEventListener('click',event=>{if(event.target===dialog)dialog.close();});
    dialog.addEventListener('close',()=>dialog.remove(),{once:true});dialog.showModal();
  }
  function mount() {
    if(!mounted){
      mounted=true;
      host().innerHTML=`<div class="watch-sticky"><div class="watch-tools"><button data-add title="Add performer" aria-label="Add performer"><i class="fa-solid fa-plus" aria-hidden="true"></i></button>
      <div class="watch-list-filters" role="group" aria-label="Filter watchlist"><div class="watch-status-toggle" role="radiogroup" aria-label="Watchlist status">${[['','fa-list','All entries'],['review','fa-user-check','Needs review'],['confirmed','fa-circle-check','Confirmed matches'],['unmatched','fa-user-slash','No matches'],['library','','In Top-Shelf library'],['no-links','fa-link-slash','No database links'],['failed','fa-triangle-exclamation','Search failed'],['searching','fa-clock','Searching']].map(([value,icon,label])=>`<label title="${label}"><input type="radio" name="watchlist-status" data-list-filter value="${value}" aria-label="${label}" ${value === listFilter ? 'checked' : ''}><span>${value === 'library' ? '<img src="/static/img/favicon.ico" alt="" aria-hidden="true">' : `<i class="fa-solid ${icon}" aria-hidden="true"></i>`}</span></label>`).join('')}</div>${Object.entries(sourceLogos).filter(([source])=>source !== 'Babepedia').map(([source,logo])=>`<button type="button" data-db-filter="${source}" title="Matches on ${source}" aria-label="Matches on ${source}" aria-pressed="false"><img src="/static/logos/${logo}.webp" alt=""></button>`).join('')}</div><input type="search" class="watch-name-search" data-name-search placeholder="Search names or aliases…" aria-label="Search watchlist names or aliases"><div class="watch-tools-right"><div class="watch-bulk">
        <div class="watch-actions" role="group" aria-label="Selection">
          <button type="button" data-select-visible title="Select visible" aria-label="Select visible"><i class="fa-solid fa-check-double" aria-hidden="true"></i></button>
          <button type="button" data-clear-selection title="Clear selection" aria-label="Clear selection"><i class="fa-solid fa-square-minus" aria-hidden="true"></i></button>
        </div>
        <div class="watch-actions" role="group" aria-label="Selected performers">
          <button type="button" data-bulk="check" title="Check selected" aria-label="Check selected"><i class="fa-solid fa-rotate" aria-hidden="true"></i></button>
          <button type="button" data-bulk="monitor" title="Monitor selected" aria-label="Monitor selected"><i class="fa-solid fa-eye" aria-hidden="true"></i></button>
          <button type="button" data-bulk="unmonitor" title="Stop monitoring selected" aria-label="Stop monitoring selected"><i class="fa-solid fa-eye-slash" aria-hidden="true"></i></button>
          <button type="button" data-bulk="remove" title="Remove selected from watchlist" aria-label="Remove selected from watchlist"><i class="fa-solid fa-trash-can" aria-hidden="true"></i></button>
        </div>
      </div><button data-all title="Check all" aria-label="Check all"><i class="fa-solid fa-rotate" aria-hidden="true"></i></button></div></div><span class="watch-status" role="status"></span></div><div class="watch-list"></div>
      <nav class="fav-pager" aria-label="Watchlist pages" style="display:none">
        <button type="button" class="fav-pager-btn" data-page="first" aria-label="First page"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M11 5l-7 7 7 7 M20 5l-7 7 7 7"/></svg></button>
        <button type="button" class="fav-pager-btn" data-page="prev" aria-label="Previous page"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M15.5 5l-7 7 7 7"/></svg></button>
        <span class="fav-pager-info" aria-live="polite" aria-atomic="true">
          <span class="fav-pager-state"></span>
          <span class="fav-pager-meta"></span>
        </span>
        <button type="button" class="fav-pager-btn" data-page="next" aria-label="Next page"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M8.5 5l7 7-7 7"/></svg></button>
        <button type="button" class="fav-pager-btn" data-page="last" aria-label="Last page"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 5l7 7-7 7 M13 5l7 7-7 7"/></svg></button>
      </nav>`;
      host().querySelectorAll('[data-list-filter]').forEach(input => input.onchange = () => {listFilter = input.value; showPage(1);});
      host().querySelectorAll('[data-db-filter]').forEach(button => button.onclick = () => {databaseFilter = databaseFilter === button.dataset.dbFilter ? '' : button.dataset.dbFilter; showPage(1);});
      host().querySelector('[data-name-search]').value = nameSearch;
      host().querySelector('[data-name-search]').oninput = event => { nameSearch = event.target.value; showPage(1); };
      host().querySelector('[data-add]').onclick=()=>openAdd();
      host().querySelector('[data-select-visible]').onclick=() => selectVisible(true);
      host().querySelector('[data-clear-selection]').onclick=() => selectVisible(false);
      host().querySelectorAll('[data-bulk]').forEach(button=>button.onclick=async()=>{
        const ids=[...selected], action=button.dataset.bulk;
        if(action==='remove' && !await window.tsConfirm(`Remove ${ids.length} watchlist entries? Library files are kept.`,{confirm:'Remove'}))return;
        button.disabled=true;
        try {await api('/bulk','POST',{ids,action});selected.clear();await load();}
        catch(e){window.toast?.(e.message,{kind:'error'});}
        finally {render();}
      });
      host().querySelector('[data-all]').onclick=async()=>{try{await api('/check','POST');await load();}catch(e){host().querySelector('.watch-status').textContent=e.message;}};
      const list=host().querySelector('.watch-list');
      list.addEventListener('change', event => {
        const input = event.target.closest('[data-select]');
        if (!input) return;
        const id = +input.dataset.select;
        if (input.checked) selected.add(id);
        else selected.delete(id);
        updateSelectionControls();
      });
      list.addEventListener('keydown',event=>{const avatar=event.target.closest('[data-photo-preview]');if(avatar&&['Enter',' '].includes(event.key)){event.preventDefault();previewPhoto(avatar);}});
      host().querySelector('.watch-list').onclick=async event=>{
        const avatar=event.target.closest('[data-photo-preview]');if(avatar){previewPhoto(avatar);return;}
        const button=event.target.closest('[data-action]');if(!button)return;
        const row=items.find(r=>r.id===+button.dataset.id);if(!row)return;
        const action=button.dataset.action;
        if(action==='monitor'){try{await api('/bulk','POST',{ids:[row.id],action:row.monitored===0?'monitor':'unmonitor'});await load();}catch(e){window.toast?.(e.message,{kind:'error'});}return;}
        if(action==='edit')return editDetails(row);
        if(action==='profile')return row.confirmed?.external_only ? editDetails(row) : profile(row.confirmed || row.library_profile);
        if(action==='review')return review(row);
        if(action==='delete'&&!await window.tsConfirm(`Remove ${row.name} from the watchlist? This does not delete library files.`,{confirm:'Remove'}))return;
        button.disabled=true;
        try{await api(`/${row.id}${action==='check'?'/check':''}`,action==='check'?'POST':'DELETE');await load();}catch(e){host().querySelector('.watch-status').textContent=e.message;button.disabled=false;}
      };
    }
    clearInterval(timer);load();timer=setInterval(load,5000);
  }
  function openAdd(name = '') {
    const dialog = document.createElement('dialog');
    dialog.className = 'watch-review watch-editor watch-add-dialog';
    dialog.setAttribute('aria-label', 'Add to Watchlist');
    const fields = [
      ['name', 'Name / alias', 'text', 150],
      ['aliases', 'Other aliases, comma separated', 'text', null],
      ['source_url', 'Source link', 'url', 2000],
      ['notes', 'Notes', 'text', 2000],
    ];
    dialog.innerHTML = `<form><header><h2>Add to Watchlist</h2><button type="button" data-close aria-label="Close">×</button></header><div class="watch-editor-fields">${fields.map(([key, label, type, limit]) => `<label class="watch-field"><span>${label}</span><input name="${key}" type="${type}" ${limit ? `maxlength="${limit}"` : ''} ${key === 'name' ? 'required' : ''}></label>`).join('')}</div><footer><span role="status" aria-live="polite"></span><button type="submit" title="Add to Watchlist" aria-label="Add to Watchlist"><i class="fa-solid fa-circle-plus" aria-hidden="true"></i></button></footer></form>`;
    const form = dialog.querySelector('form');
    form.elements.name.value = String(name).trim().slice(0, 150);
    dialog.querySelector('[data-close]').onclick = () => dialog.close();
    dialog.addEventListener('close', () => dialog.remove(), {once: true});
    form.onsubmit = async event => {
      event.preventDefault();
      const button = form.querySelector('[type=submit]');
      if (button.disabled) return;
      const data = Object.fromEntries(new FormData(form));
      data.name = data.name.trim();
      if (!data.name) { form.elements.name.focus(); return; }
      data.aliases = data.aliases.split(',').map(value => value.trim()).filter(Boolean);
      button.disabled = true;
      try {
        await api('', 'POST', data);
        dialog.close();
        window.toast?.('Added to Watchlist');
        await load();
      } catch (error) {
        form.querySelector('[role=status]').textContent = error.message;
        button.disabled = false;
      }
    };
    document.body.appendChild(dialog);
    dialog.showModal();
    form.elements.name.focus();
  }
  window.PerformerWatchlist={mount,openAdd};
})();
