import React, { useEffect, useState } from 'react';
import { Pressable, Text, View } from 'react-native';
import { PageHeading, PageSection, PageState } from './PageChrome';
import { ArtworkImage } from '../ui/ArtworkImage';
import { Button } from '../ui/Button';
import { CardRow } from '../ui/CardRow';
import { RatingSheet } from '../ui/RatingSheet';
import { SelectField } from '../ui/SelectField';
import { TextField } from '../ui/TextField';
import { ScrollRow, Tabs } from '../ui/controls/Navigation';
import { textRoles } from '../ui/textRoles';

const tabs = ['Overview', 'Videos', 'Channels', 'History'].map(label => ({ label, key: label.toLowerCase() }));
const formats = { all: 'All formats', regular: 'Regular videos', short: 'Shorts', live: 'Live & replays', unknown: 'Unknown' };
const periods = { '1': 'Today', '7': 'Last 7 days', '30': 'Last 30 days', month: 'Calendar month', all: 'All time' };
const tools = { flexDirection: 'row', alignItems: 'center', flexWrap: 'wrap', gap: 10 };
const initial = { view: 'overview', format: 'all', days: '30', offset: 0, limit: 24, sort: 'recent', filter: 'all', q: '' };
const defaultMonth = () => {
  const today = new Date();
  return today.getFullYear() + '-' + String(today.getMonth() + 1).padStart(2, '0');
};
function duration(seconds) {
  if (seconds == null) return 'Unknown';
  if (seconds < 60) return seconds + 's';
  const hours = Math.floor(seconds / 3600);
  return (hours ? hours + 'h ' : '') + Math.floor(seconds % 3600 / 60) + 'm';
}
function useResult(request, query) {
  const [result, setResult] = useState({});
  const [attempt, retry] = useState(0);
  const key = JSON.stringify(query);
  useEffect(() => {
    if (!key || key === 'null') return undefined;
    const controller = new AbortController();
    request(JSON.parse(key), controller.signal).then(data => {
      if (!controller.signal.aborted) setResult({ key, data });
    }, error => {
      if (!controller.signal.aborted) setResult({ key, error: error.message });
    });
    return () => controller.abort();
  }, [request, key, attempt]);
  return { ...(key === result.key ? result : {}), retry: () => { setResult({}); retry(value => value + 1); } };
}

export function VideoLibrary({ request, palette, navigation, onAdvanced }) {
  const [query, setQuery] = useState(() => ({ ...initial, month: defaultMonth(), ...navigation.initial }));
  const [search, setSearch] = useState(query.q);
  const [stack, setStack] = useState([]);
  const [width, setWidth] = useState(1000);
  const detail = stack.at(-1);
  const page = useResult(request, query);
  const sheet = useResult(request, detail && { ...query, offset: 0, ...detail.query });
  const colors = { ...palette, ghost: { background: 'transparent', pressed: palette.surfaceStrong, hovered: palette.surfaceMuted, text: palette.textSecondary, border: palette.border }, placeholder: palette.surfaceMuted, surfaceHover: palette.surfaceStrong };
  const panel = { backgroundColor: colors.surface, borderRadius: 12, padding: 16, gap: 8 };
  const update = (fields, remember = true) => {
    const next = { ...query, offset: 0, ...fields };
    if (remember) navigation.push(next, query);
    setQuery(next);
    setStack([]);
  };
  useEffect(() => navigation.subscribe(value => {
    const next = { ...initial, month: defaultMonth(), ...value };
    setQuery(next); setSearch(next.q); setStack([]);
  }), [navigation]);
  useEffect(() => {
    if (search === query.q) return undefined;
    const timer = setTimeout(() => update({ q: search }, false), 250);
    return () => clearTimeout(timer);
  }, [search, query]);
  const home = view => { setSearch(''); update({ view, q: '', filter: 'all', sort: 'recent' }); };
  const open = (title, fields) => setStack(current => [...current, { title, query: fields }]);
  const changeDetail = fields => setStack(current => [...current.slice(0, -1), { ...detail, query: { ...detail.query, offset: 0, ...fields } }]);
  const text = (value, role = 'secondary', muted = false) => <Text style={[textRoles[role], { color: muted ? colors.textMuted : colors.text }]}>{value}</Text>;
  const action = (label, onPress) => <Button palette={colors} label={label} tone="ghost" onPress={onPress} />;
  const pick = (label, field, options) => <SelectField label={label} labelHidden palette={colors} value={query[field]}
    options={Object.entries(options).map(([value, caption]) => ({ value, label: caption }))} onChange={event => update({ [field]: event.target.value })} />;
  function monthPicker() {
    const [year, month] = query.month.split('-');
    const current = new Date().getFullYear();
    const years = Array.from({ length: current - 2004 }, (_, i) => String(current - i));
    const months = Array.from({ length: 12 }, (_, i) => ({
      value: String(i + 1).padStart(2, '0'),
      label: new Date(2000, i, 1).toLocaleString(undefined, { month: 'long' }),
    }));
    return <>
      <SelectField label="Month" labelHidden palette={colors} value={month} options={months}
        onChange={event => update({ month: year + '-' + event.target.value })} />
      <SelectField label="Year" labelHidden palette={colors} value={year}
        options={years.map(value => ({ value, label: value }))}
        onChange={event => update({ month: event.target.value + '-' + month })} />
    </>;
  }
  const videoTitle = video => open(video.title, { view: 'video', id: video.id, ...(query.view === 'videos' && !detail ? { days: 'all' } : {}) });
  const image = (video, wide) => <ArtworkImage src={video.image} variant="backdrop" palette={colors}
    style={{ width: wide ? '100%' : 92, aspectRatio: 16 / 9, borderRadius: 8 }} />;
  const runtime = seconds => [Math.floor(seconds / 3600), Math.floor(seconds / 60) % 60, seconds % 60]
    .slice(seconds >= 3600 ? 0 : 1).map(value => String(value).padStart(2, '0')).join(':');
  const videoInfo = video => [video.channel || 'Unknown channel', video.format === 'regular' ? '' : formats[video.format] || 'Replay', video.length ? runtime(video.length) : 'Length unknown'].filter(Boolean).join(' · ');
  const videoRow = (video, label, key = video.id) => <CardRow key={key} leading={image(video)} accessibilityLabel={video.title} onPress={() => videoTitle(video)}>
    {label ? text(label, 'caption', true) : null}{text(video.title, 'body')}{text(videoInfo(video), 'caption', true)}
  </CardRow>;
  const channelRow = (row, rank) => <CardRow key={row.channel} leading={text(rank, 'caption', true)} trailing={text(duration(row.seconds))}
    onPress={() => open(row.channel || 'Unknown channel', { view: 'channel', channel: row.channel, scope: 'watched' })} accessibilityLabel={row.channel || 'Unknown channel'}>
    {text(row.channel || 'Unknown channel', 'body')}{text(row.watched + ' watched · ' + row.library + ' in library', 'caption', true)}
  </CardRow>;
  const plays = (rows, drill = true) => rows.map(play => {
    const label = new Date(play.date).toLocaleDateString(undefined, { month: 'short', day: 'numeric', year: 'numeric' }) + ' · ' + duration(play.seconds) + (play.estimated ? ' estimated' : '');
    return drill ? videoRow(play.video, label, play.id) : <CardRow key={play.id}>{text(label)}</CardRow>;
  });
  const grid = (rows, shelf = false) => {
    const tiles = rows.map(video => <Pressable accessibilityRole="button" accessibilityLabel={video.title} onPress={() => videoTitle(video)} key={video.id}
      style={{ width: shelf ? 205 : Math.max(140, Math.floor((width + 12) / Math.max(1, Math.floor(width / 195))) - 12), gap: 6 }}>
      {image(video, true)}{text(video.title, 'body')}{text(videoInfo(video), 'caption', true)}
    </Pressable>);
    return shelf ? <ScrollRow palette={colors} gap={12}>{tiles}</ScrollRow> : <View style={[tools, { alignItems: 'flex-start', gap: 12 }]}>{tiles}</View>;
  };
  const summary = entries => <View style={[tools, panel]}>{entries.map(([label, value]) => <View key={label} style={{ flexGrow: 1, padding: 8 }}>
    {text(label, 'caption', true)}{text(value, 'metric')}</View>)}</View>;
  const empty = message => <PageState palette={colors} state="empty" empty={{ title: message, body: 'Try another format or period.' }} />;
  const reset = () => { setSearch(''); update({ ...initial, view: query.view, days: 'all' }); };
  const state = result => result.error ? <PageState palette={colors} state="error" error={{ body: result.error }} onRetry={result.retry} /> : <PageState palette={colors} state="loading" />;
  const section = (title, children, actions) => <PageSection palette={colors} title={title} actions={actions}>{children}</PageSection>;
  const pager = (data, offset, go) => offset || data.more ? <View style={tools}>
    {offset ? action('Previous', () => go({ offset: Math.max(0, offset - query.limit) })) : null}
    {text((offset + 1) + '–' + (offset + data.rows.length))}
    {data.more ? action('Next', () => go({ offset: offset + query.limit })) : null}</View> : null;
  function overview(data) {
    const { stats } = data;
    if (!stats.plays) return <>{empty('No plays in this period')}{action('Reset filters', reset)}</>;
    const peakDay = data.daily.reduce((best, day) => day.seconds > best.seconds ? day : best, data.daily[0]);
    const peak = Math.max(1, peakDay?.seconds || 0);
    return <>
      {section('Watching activity', <>
        {summary([['Watch time', duration(stats.seconds)], ['Plays', stats.plays], ['Videos watched', stats.videos], ['Channels', stats.channels]])}
        {data.daily.length ? <ScrollRow palette={colors} gap={4}>{data.daily.map(day => <Pressable key={day.date} accessibilityRole="button"
          accessibilityLabel={day.date + ' · ' + duration(day.seconds)} onPress={() => open(day.date, { view: 'day', date: day.date })}
          style={{ height: 88, justifyContent: 'flex-end', width: Math.max(16, Math.min(44, (width - 8) / data.daily.length - 4)) }}>
          <View style={{ height: Math.max(2, 62 * day.seconds / peak), borderRadius: 3, backgroundColor: colors.accent }} />
          {text(day.date.slice(-2), 'caption', true)}</Pressable>)}</ScrollRow> : null}
        {text('Daily watch time · ' + (data.daily[0]?.date || '') + ' — ' + (data.daily.at(-1)?.date || '') + (peakDay?.seconds ? ' · Peak ' + peakDay.date + ' · ' + duration(peakDay.seconds) : ''), 'caption', true)}
        {text(stats.estimated + ' estimated plays · ' + stats.missing + ' plays without watch time', 'caption', true)}
        {query.format === 'all' ? <View style={tools}>{data.breakdown.map(row => <Button key={row.format} tone="ghost" palette={colors}
          label={(formats[row.format] || row.format) + ' · ' + duration(row.seconds) + ' · ' + row.plays + ' plays'} onPress={() => update({ format: row.format })} />)}</View> : null}
      </>)}
      <View style={{ flexDirection: width > 820 ? 'row' : 'column', gap: 24 }}>
        <View style={{ flex: 1 }}>{section('Top channels', <View style={panel}>{data.channels.map((row, i) => channelRow(row, i + 1))}</View>, action('View all', () => home('channels')))}</View>
        <View style={{ flex: 1 }}>{section(query.format === 'short' ? 'Shorts highlights' : 'Video highlights', <View style={panel}>{data.highlights.length ? data.highlights.map(row => videoRow(row.video, row.label + (row.video.plays > 1 ? ' · ' + row.video.plays + ' plays' : ''), row.label)) : text('No highlights in this period.', 'secondary', true)}</View>)}</View>
      </View>
      {section('Recently watched', grid(data.recent, true), action('History', () => home('history')))}
    </>;
  }
  function detailBody(data) {
    let rows;
    if (detail.query.view === 'channel') {
      const row = data.summary;
      rows = <>{summary([['Watch time', duration(row.seconds)], ['Plays', row.plays], ['Videos watched', row.watched]])}
        <Tabs label="Channel videos" selected={detail.query.scope} items={[{ key: 'watched', label: 'Watched · ' + row.watched }, { key: 'library', label: 'In library · ' + row.library }]}
          onSelect={scope => changeDetail({ scope })} palette={colors} />{data.rows.map(video => videoRow(video))}</>;
    } else {
      rows = <>{data.video ? <>{image(data.video, true)}{text(videoInfo(data.video))}</> : null}{plays(data.rows, detail.query.view !== 'video')}</>;
    }
    return <View style={{ gap: 12 }}>{rows}{!data.rows.length ? text('No plays in this period.') : null}{pager(data, detail.query.offset || 0, changeDetail)}</View>;
  }
  const data = page.data;
  const videos = query.view === 'videos';
  return <View testID="video-library" style={{ gap: 20 }} onLayout={event => setWidth(event.nativeEvent.layout.width)}>
    <PageHeading title="Video" actions={action('Advanced library', onAdvanced)} palette={colors} />
    <Tabs label="Video" items={tabs} selected={query.view} onSelect={home} palette={colors} />
    <View style={tools}>{pick('Video format', 'format', formats)}
      {videos ? <><TextField label="Search videos or channels" labelHidden placeholder="Search videos or channels" value={search} onChangeText={setSearch} palette={colors} />
        {pick('Library filter', 'filter', { all: 'All entries', rewatched: 'Rewatched', missing: 'Missing length' })}
        {pick('Sort videos', 'sort', { recent: 'Recently watched', longest: 'Longest', shortest: 'Shortest', plays: 'Most played' })}</> : pick('Watching period', 'days', periods)}
      {!videos && query.days === 'month' ? monthPicker() : null}
    </View>
    {!data ? state(page) : query.view === 'overview' ? overview(data) : section(videos ? 'Your library' : query.view === 'channels' ? 'Channels by watch time' : 'Watch history',
      <>{!data.rows.length ? <>{empty('No matches')}{action('Reset filters', reset)}</> : videos ? grid(data.rows) : query.view === 'channels' ? data.rows.map((row, i) => channelRow(row, query.offset + i + 1)) : plays(data.rows)}{pager(data, query.offset, update)}</>)}
    {detail ? <RatingSheet open title={detail.title} subtitle={formats[query.format] + ' · ' + (query.view === 'videos' ? 'All time' : query.days === 'month' ? query.month : periods[query.days])}
      onClose={() => setStack([])} back={stack.length > 1 ? { label: 'Back', onPress: () => setStack(current => current.slice(0, -1)) } : undefined} palette={colors}>
      {sheet.data ? detailBody(sheet.data) : state(sheet)}
    </RatingSheet> : null}
  </View>;
}
