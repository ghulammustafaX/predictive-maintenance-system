(() => {
    const {byId: $, element: el} = window.Module07Dashboard;
    const iso = d => d.toISOString().slice(0,10);
    const date = s => new Date(s + 'T00:00:00Z');
    const move = (s,n) => iso(new Date(date(s).getTime() + 86400000*n));
    const today = () => iso(new Date());
    const focus = $('focusDate'), view = $('view');
    let start, end, mode;

    function range() {
        mode = view.value;
        if (!focus.value || !focus.validity.valid) focus.value = today();
        const value = focus.value;
        start = end = value;
        if (mode === 'month') {
            start = value.slice(0,7) + '-01';
            const d = date(start);
            d.setUTCMonth(d.getUTCMonth()+1,0);
            end = iso(d);
        } else if (mode === 'week') {
            start = move(value, -((date(value).getUTCDay()+6)%7));
            end = move(start,6);
        }
        const agenda = !['month','week','day'].includes(mode);
        for (const id of ['back','forward','focusDate']) $(id).disabled = agenda;
        $('range').textContent = agenda ? view.selectedOptions[0].textContent : start + ' to ' + end;
        if (mode === 'upcoming') return {upcoming_days:29};
        if (mode === 'overdue') return {overdue:true};
        return agenda ? {status:mode} : {date_from:start,date_to:end};
    }

    function init(refresh) {
        focus.value = today();
        focus.onchange = view.onchange = refresh;
        $('today').onclick = () => { focus.value = today(); view.value = 'day'; refresh(); };
        for (const [id,n] of [['back',-1],['forward',1]]) {
            $(id).onclick = () => {
                const d = date(start);
                if (mode === 'month') d.setUTCMonth(d.getUTCMonth()+n);
                else d.setUTCDate(d.getUTCDate()+n*(mode === 'week'?7:1));
                focus.value = iso(d);
                refresh();
            };
        }
    }

    function render(rows, open) {
        const grid = el('div');
        const period = ['month','week'].includes(mode);
        grid.className = period ? 'days' : 'days agenda';
        const dates = new Set();
        if (period) {
            for (let day=start; day<=end && dates.size<31; day=move(day,1)) dates.add(day);
        } else rows.forEach(r => dates.add(r.planned_date));
        for (const day of [...dates].sort()) {
            const cell = el('article');
            if (day === today()) cell.className = 'current';
            if (period && day === start) cell.style.gridColumnStart = (date(day).getUTCDay()+6)%7+1;
            cell.append(el('strong',date(day).toLocaleDateString('en-GB',{weekday:'short',day:'numeric',month:'short',year:period?undefined:'numeric',timeZone:'UTC'})));
            for (const r of rows.filter(r => r.planned_date === day)) {
                const done = ['completed','verified'].includes(r.status);
                const late = !done && r.status !== 'cancelled' && day < today();
                const button = el('button',[r.title,r.dataset_id+' / '+r.unit_id,r.priority,r.assigned_engineer_id||'Unassigned',
                    r.status.replaceAll('_',' '),r.id].join(' · ') + (late?' · Overdue':''));
                button.className = 'entry ' + (done?'done':late?'late':'');
                button.onclick = () => open(r);
                cell.append(button);
            }
            grid.append(cell);
        }
        $('results').replaceChildren(grid);
    }
    window.MaintenanceCalendar = {init, range, render};
})();
