import fs from 'node:fs/promises';
import path from 'node:path';

const ROOT = path.resolve(process.cwd());
const BASE_URL = 'https://mohammedi-dev.github.io/aiostreams-streaming-hubs';
const ASSET_V = '3';
const CURRENT_YEAR = new Date().getUTCFullYear();

const JW_ENDPOINT = 'https://apis.justwatch.com/graphql';
const JW_QUERY = `
query GetPopularTitles($country: Country!, $language: Language!, $first: Int!, $after: String, $sortBy: PopularTitlesSorting!, $filter: TitleFilter) {
  popularTitles(country: $country, first: $first, after: $after, sortBy: $sortBy, filter: $filter) {
    edges {
      node {
        objectType
        content(country: $country, language: $language) {
          title
          originalReleaseYear
          shortDescription
          externalIds { imdbId }
          scoring { imdbScore imdbVotes }
        }
      }
    }
    pageInfo { hasNextPage endCursor }
  }
}`;

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function fetchJW({ packages, genres, objectType, sortBy = 'POPULAR', limit = 60, minYear = null, minVotes = 0, minScore = null }) {
  const filter = { objectTypes: [objectType] };
  if (packages?.length) filter.packages = packages;
  if (genres?.length) filter.genres = genres;
  if (minYear) filter.releaseYear = { min: minYear };
  if (minScore) filter.imdbScore = { min: minScore };

  const collected = [];
  const seen = new Set();
  let after = null;
  const maxPages = minVotes > 0 ? 4 : 2;

  for (let page = 0; page < maxPages && collected.length < limit; page++) {
    const res = await fetch(JW_ENDPOINT, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AIOStreamsHubs/2.0',
      },
      body: JSON.stringify({
        operationName: 'GetPopularTitles',
        variables: {
          country: 'US',
          language: 'en',
          first: 80,
          after,
          sortBy,
          filter,
        },
        query: JW_QUERY,
      }),
    });

    if (!res.ok) {
      throw new Error(`JustWatch HTTP ${res.status} for ${JSON.stringify(filter)} sort=${sortBy}`);
    }
    const json = await res.json();
    const edges = json?.data?.popularTitles?.edges ?? [];
    for (const edge of edges) {
      const node = edge?.node;
      const c = node?.content;
      const imdbId = c?.externalIds?.imdbId;
      if (!imdbId || !imdbId.startsWith('tt') || seen.has(imdbId)) continue;
      const votes = c?.scoring?.imdbVotes ?? 0;
      const score = c?.scoring?.imdbScore ?? null;
      if (minVotes > 0 && votes < minVotes) continue;
      seen.add(imdbId);
      const stremioType = objectType === 'SHOW' ? 'series' : 'movie';
      const item = {
        id: imdbId,
        type: stremioType,
        name: c.title || imdbId,
        poster: `https://images.metahub.space/poster/medium/${imdbId}/img`,
        posterShape: 'poster',
      };
      if (c.originalReleaseYear) item.releaseInfo = String(c.originalReleaseYear);
      if (score) item.imdbRating = Number(score).toFixed(1);
      if (c.shortDescription) item.description = c.shortDescription;
      collected.push(item);
      if (collected.length >= limit) break;
    }

    const pageInfo = json?.data?.popularTitles?.pageInfo;
    if (!pageInfo?.hasNextPage || !pageInfo?.endCursor) break;
    after = pageInfo.endCursor;
    await sleep(120);
  }
  return collected;
}

async function fetchWikidataStudio({ qids, isSeries = false, limit = 60 }) {
  const values = qids.map((q) => `wd:${q}`).join(' ');
  const typeFilter = isSeries
    ? '{ ?item wdt:P31/wdt:P279* wd:Q5398426 . }' // television series
    : '{ ?item wdt:P31/wdt:P279* wd:Q11424 . }';   // film

  const sparql = `
    SELECT ?imdb (SAMPLE(?label) AS ?title) (MIN(YEAR(?date)) AS ?year) (COUNT(DISTINCT ?sitelink) AS ?pop) WHERE {
      VALUES ?studio { ${values} }
      ?item wdt:P272|wdt:P750 ?studio .
      ${typeFilter}
      ?item wdt:P345 ?imdb .
      FILTER(STRSTARTS(?imdb, "tt"))
      ?item rdfs:label ?label .
      FILTER(LANG(?label) = "en")
      OPTIONAL { ?item wdt:P577 ?date . }
      OPTIONAL { ?sitelink schema:about ?item . }
    }
    GROUP BY ?imdb
    ORDER BY DESC(?pop)
    LIMIT ${limit * 2}
  `;

  const url = `https://query.wikidata.org/sparql?format=json&query=${encodeURIComponent(sparql)}`;
  const res = await fetch(url, {
    headers: {
      'Accept': 'application/sparql-results+json',
      'User-Agent': 'AIOStreamsStreamingHubs/2.0 (https://github.com/mohammedi-dev/aiostreams-streaming-hubs)',
    },
  });
  if (!res.ok) throw new Error(`Wikidata HTTP ${res.status} for ${qids.join(',')}`);
  const data = await res.json();
  const rows = data?.results?.bindings ?? [];
  const seen = new Set();
  const out = [];
  for (const r of rows) {
    const imdbId = r?.imdb?.value;
    const title = r?.title?.value;
    if (!imdbId || !title || seen.has(imdbId)) continue;
    seen.add(imdbId);
    const yearNum = r?.year?.value ? parseInt(r.year.value, 10) : null;
    if (yearNum && yearNum > CURRENT_YEAR + 1) continue;
    const item = {
      id: imdbId,
      type: isSeries ? 'series' : 'movie',
      name: title,
      poster: `https://images.metahub.space/poster/medium/${imdbId}/img`,
      posterShape: 'poster',
      _year: yearNum || 0,
    };
    if (yearNum) item.releaseInfo = String(yearNum);
    out.push(item);
    if (out.length >= limit) break;
  }
  return out;
}

async function writeJson(relPath, obj) {
  const full = path.join(ROOT, relPath);
  await fs.mkdir(path.dirname(full), { recursive: true });
  await fs.writeFile(full, JSON.stringify(obj, null, 2), 'utf8');
}

function stripPrivate(items) {
  return items.map(({ _year, ...rest }) => rest);
}

const STREAMING_SERVICES = [
  { slug: 'netflix', id: 'sh_netflix', name: 'Netflix', pkg: 'nfx', desc: 'Trending, Latest, Popular, Top Rated & Top 10 on Netflix.', seriesFirst: false, minMovieVotes: 12000, minShowVotes: 5000, hasTop10: true },
  { slug: 'disneyplus', id: 'sh_disneyplus', name: 'Disney+', pkg: 'dnp', desc: 'Trending, Latest, Popular & Top Rated on Disney+.', seriesFirst: false, minMovieVotes: 10000, minShowVotes: 4000 },
  { slug: 'primevideo', id: 'sh_primevideo', name: 'Prime Video', pkg: 'amp', desc: 'Trending, Latest, Popular & Top Rated on Prime Video.', seriesFirst: false, minMovieVotes: 10000, minShowVotes: 4000 },
  { slug: 'hbomax', id: 'sh_hbomax', name: 'HBO Max', pkg: 'mxx', desc: 'Trending, Latest, Popular & Top Rated on HBO Max.', seriesFirst: false, minMovieVotes: 10000, minShowVotes: 5000 },
  { slug: 'hulu', id: 'sh_hulu', name: 'Hulu', pkg: 'hlu', desc: 'Trending, Latest, Popular & Top Rated on Hulu.', seriesFirst: false, minMovieVotes: 8000, minShowVotes: 4000 },
  { slug: 'crunchyroll', id: 'sh_crunchyroll', name: 'Crunchyroll', pkg: 'cru', desc: 'Trending, Latest, Popular & Top Rated Anime on Crunchyroll.', seriesFirst: true, minMovieVotes: 2000, minShowVotes: 2500 },
  { slug: 'appletv', id: 'sh_appletv', name: 'Apple TV+', pkg: 'atp', desc: 'Trending, Latest, Popular & Top Rated Apple Originals.', seriesFirst: false, minMovieVotes: 5000, minShowVotes: 3000 },
];

const STUDIOS = [
  { slug: 'studio-a24', id: 'sh_studio_a24', name: 'A24', qids: ['Q16248298'], desc: 'Acclaimed films and series from A24.', hasSeries: true },
  { slug: 'studio-marvel', id: 'sh_studio_marvel', name: 'Marvel', qids: ['Q367466'], desc: 'Marvel Studios films and series.', hasSeries: true },
  { slug: 'studio-dc', id: 'sh_studio_dc', name: 'DC', qids: ['Q31197934', 'Q24192524', 'Q2924461'], desc: 'DC films and series.', hasSeries: true },
  { slug: 'studio-ghibli', id: 'sh_studio_ghibli', name: 'Studio Ghibli', qids: ['Q182950'], desc: 'Beloved animated masterpieces from Studio Ghibli.', hasSeries: false },
  { slug: 'studio-pixar', id: 'sh_studio_pixar', name: 'Pixar', qids: ['Q127552'], desc: 'Feature films from Pixar Animation Studios.', hasSeries: false },
  { slug: 'studio-dreamworks', id: 'sh_studio_dreamworks', name: 'DreamWorks', qids: ['Q500088'], desc: 'Animated films and shows from DreamWorks Animation.', hasSeries: true },
  { slug: 'studio-lucasfilm', id: 'sh_studio_lucasfilm', name: 'Lucasfilm', qids: ['Q242446'], desc: 'Star Wars, Indiana Jones & Lucasfilm originals.', hasSeries: true },
  { slug: 'studio-universal', id: 'sh_studio_universal', name: 'Universal', qids: ['Q168383'], desc: 'Iconic movies from Universal Pictures.', hasSeries: false },
];

const GENRES = [
  { slug: 'genre-action', id: 'sh_genre_action', name: 'Action', code: 'act', desc: 'High-octane Action movies and series.' },
  { slug: 'genre-horror', id: 'sh_genre_horror', name: 'Horror', code: 'hrr', desc: 'Scary and suspenseful Horror movies and series.' },
  { slug: 'genre-scifi', id: 'sh_genre_scifi', name: 'Sci-Fi', code: 'scf', desc: 'Mind-bending Science Fiction movies and series.' },
  { slug: 'genre-thriller', id: 'sh_genre_thriller', name: 'Thriller', code: 'trl', desc: 'Edge-of-your-seat Thrillers.' },
  { slug: 'genre-comedy', id: 'sh_genre_comedy', name: 'Comedy', code: 'cmy', desc: 'Top Comedy movies and series.' },
  { slug: 'genre-animation', id: 'sh_genre_animation', name: 'Animation', code: 'ani', desc: 'Animated films, anime, and series.' },
  { slug: 'genre-drama', id: 'sh_genre_drama', name: 'Drama', code: 'drm', desc: 'Award-winning Drama movies and series.' },
  { slug: 'genre-fantasy', id: 'sh_genre_fantasy', name: 'Fantasy', code: 'fnt', desc: 'Epic Fantasy worlds in film and television.' },
];

async function main() {
  const internalCatalogs = [];

  async function saveCatalog(type, id, name, items) {
    if (!items || items.length === 0) return false;
    await writeJson(`catalog/${type}/${id}.json`, { metas: stripPrivate(items) });
    internalCatalogs.push({ type, id, name });
    return true;
  }

  // 1. STREAMING SERVICES
  console.log('--- Fetching Streaming Services ---');
  const serviceCollectionMetas = [];
  for (const s of STREAMING_SERVICES) {
    console.log(`Building ${s.name}...`);
    const sources = [];

    const [trendM, trendS, latestM, latestS, popM, popS, topM, topS] = await Promise.all([
      fetchJW({ packages: [s.pkg], objectType: 'MOVIE', sortBy: 'TRENDING', limit: 40 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'SHOW', sortBy: 'TRENDING', limit: 40 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'MOVIE', sortBy: 'POPULAR', minYear: CURRENT_YEAR - 1, limit: 40 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'SHOW', sortBy: 'POPULAR', minYear: CURRENT_YEAR - 1, limit: 40 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'MOVIE', sortBy: 'POPULAR', limit: 80 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'SHOW', sortBy: 'POPULAR', limit: 80 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'MOVIE', sortBy: 'IMDB_SCORE', minScore: 7, minVotes: s.minMovieVotes, limit: 60 }).catch(() => []),
      fetchJW({ packages: [s.pkg], objectType: 'SHOW', sortBy: 'IMDB_SCORE', minScore: 7, minVotes: s.minShowVotes, limit: 60 }).catch(() => []),
    ]);

    const addPart = async (type, suffix, label, items) => {
      const catId = `hub_${s.slug}_${suffix}`;
      if (await saveCatalog(type, catId, `${s.name} — ${label}`, items)) {
        sources.push({ type, catalogId: catId, name: label });
      }
    };

    if (s.hasTop10) {
      sources.push({ addonId: 'pw.ers.netflix-catalog', type: 'movie', catalogId: 'netflix-top10-global', name: 'Netflix Top 10 — Movies' });
      sources.push({ addonId: 'pw.ers.netflix-catalog', type: 'series', catalogId: 'netflix-top10-global', name: 'Netflix Top 10 — Series' });
    }

    if (s.seriesFirst) {
      await addPart('series', 'trending_shows', `Trending ${s.name} — Series`, trendS);
      await addPart('series', 'latest_shows', `Latest ${s.name} — Series`, latestS);
      await addPart('movie', 'trending_movies', `Trending ${s.name} — Movies`, trendM);
      await addPart('movie', 'latest_movies', `Latest ${s.name} — Movies`, latestM);
      await addPart('series', 'popular_shows', `${s.name} — Series`, popS);
      await addPart('movie', 'popular_movies', `${s.name} — Movies`, popM);
      await addPart('series', 'top_shows', `Top Rated ${s.name} — Series`, topS);
      await addPart('movie', 'top_movies', `Top Rated ${s.name} — Movies`, topM);
    } else {
      await addPart('movie', 'trending_movies', `Trending ${s.name} — Movies`, trendM);
      await addPart('series', 'trending_shows', `Trending ${s.name} — Series`, trendS);
      await addPart('movie', 'latest_movies', `Latest ${s.name} — Movies`, latestM);
      await addPart('series', 'latest_shows', `Latest ${s.name} — Series`, latestS);
      await addPart('movie', 'popular_movies', `${s.name} — Movies`, popM);
      await addPart('series', 'popular_shows', `${s.name} — Series`, popS);
      await addPart('movie', 'top_movies', `Top Rated ${s.name} — Movies`, topM);
      await addPart('series', 'top_shows', `Top Rated ${s.name} — Series`, topS);
    }

    console.log(`  -> ${s.name}: ${sources.length} rows (popM=${popM.length}, popS=${popS.length}, topM=${topM.length}, topS=${topS.length})`);

    const tileUrl = `${BASE_URL}/assets/${s.slug}.png?v=${ASSET_V}`;
    const logoUrl = `${BASE_URL}/assets/${s.slug}-logo.png?v=${ASSET_V}`;
    const bgUrl = `${BASE_URL}/assets/${s.slug}-bg.png?v=${ASSET_V}`;
    const colBlock = { layout: 'rows', showAll: false, sources };

    const meta = {
      id: s.id,
      type: 'collections',
      name: s.name,
      description: s.desc,
      poster: tileUrl,
      landscapePoster: tileUrl,
      logo: logoUrl,
      background: bgUrl,
      posterShape: 'landscape',
      collection: colBlock,
    };
    serviceCollectionMetas.push(meta);
    await writeJson(`meta/collections/${s.id}.json`, { meta });
    await sleep(250);
  }
  await writeJson('catalog/collections/streaming-services.json', { metas: serviceCollectionMetas });

  // 2. STUDIOS
  console.log('--- Fetching Studios ---');
  const studioCollectionMetas = [];
  for (const st of STUDIOS) {
    console.log(`Building Studio: ${st.name}...`);
    const sources = [];
    let movies = [];
    let series = [];
    try {
      movies = await fetchWikidataStudio({ qids: st.qids, isSeries: false, limit: 60 });
    } catch (e) {
      console.warn(`  Wikidata movies error for ${st.name}: ${e.message}`);
    }
    await sleep(400);
    if (st.hasSeries) {
      try {
        series = await fetchWikidataStudio({ qids: st.qids, isSeries: true, limit: 40 });
      } catch (e) {
        console.warn(`  Wikidata series error for ${st.name}: ${e.message}`);
      }
      await sleep(400);
    }

    const latestMovies = [...movies].filter((m) => m._year >= 2015).sort((a, b) => b._year - a._year).slice(0, 40);

    if (await saveCatalog('movie', `hub_${st.slug}_popular`, `${st.name} — Popular Movies`, movies)) {
      sources.push({ type: 'movie', catalogId: `hub_${st.slug}_popular`, name: `${st.name} — Popular Movies` });
    }
    if (latestMovies.length >= 4 && await saveCatalog('movie', `hub_${st.slug}_latest`, `${st.name} — Latest Movies`, latestMovies)) {
      sources.push({ type: 'movie', catalogId: `hub_${st.slug}_latest`, name: `${st.name} — Latest Releases` });
    }
    if (series.length >= 3 && await saveCatalog('series', `hub_${st.slug}_series`, `${st.name} — Series`, series)) {
      sources.push({ type: 'series', catalogId: `hub_${st.slug}_series`, name: `${st.name} — Series` });
    }

    console.log(`  -> ${st.name}: ${sources.length} rows (movies=${movies.length}, latest=${latestMovies.length}, series=${series.length})`);

    const tileUrl = `${BASE_URL}/assets/${st.slug}.png?v=${ASSET_V}`;
    const logoUrl = `${BASE_URL}/assets/${st.slug}-logo.png?v=${ASSET_V}`;
    const bgUrl = `${BASE_URL}/assets/${st.slug}-bg.png?v=${ASSET_V}`;
    const meta = {
      id: st.id,
      type: 'collections',
      name: st.name,
      description: st.desc,
      poster: tileUrl,
      landscapePoster: tileUrl,
      logo: logoUrl,
      background: bgUrl,
      posterShape: 'landscape',
      collection: { layout: 'rows', showAll: false, sources },
    };
    studioCollectionMetas.push(meta);
    await writeJson(`meta/collections/${st.id}.json`, { meta });
  }
  await writeJson('catalog/collections/studios.json', { metas: studioCollectionMetas });

  // 3. GENRES
  console.log('--- Fetching Genres ---');
  const genreCollectionMetas = [];
  for (const gn of GENRES) {
    console.log(`Building Genre: ${gn.name}...`);
    const sources = [];
    const [trendM, trendS, popM, popS, topM, topS] = await Promise.all([
      fetchJW({ genres: [gn.code], objectType: 'MOVIE', sortBy: 'TRENDING', limit: 40 }).catch(() => []),
      fetchJW({ genres: [gn.code], objectType: 'SHOW', sortBy: 'TRENDING', limit: 40 }).catch(() => []),
      fetchJW({ genres: [gn.code], objectType: 'MOVIE', sortBy: 'POPULAR', limit: 80 }).catch(() => []),
      fetchJW({ genres: [gn.code], objectType: 'SHOW', sortBy: 'POPULAR', limit: 80 }).catch(() => []),
      fetchJW({ genres: [gn.code], objectType: 'MOVIE', sortBy: 'IMDB_SCORE', minScore: 7.2, minVotes: 25000, limit: 60 }).catch(() => []),
      fetchJW({ genres: [gn.code], objectType: 'SHOW', sortBy: 'IMDB_SCORE', minScore: 7.5, minVotes: 10000, limit: 60 }).catch(() => []),
    ]);

    const addPart = async (type, suffix, label, items) => {
      const catId = `hub_${gn.slug}_${suffix}`;
      if (await saveCatalog(type, catId, `${gn.name} — ${label}`, items)) {
        sources.push({ type, catalogId: catId, name: label });
      }
    };

    await addPart('movie', 'trending_movies', `Trending ${gn.name} — Movies`, trendM);
    await addPart('series', 'trending_shows', `Trending ${gn.name} — Series`, trendS);
    await addPart('movie', 'popular_movies', `Popular ${gn.name} — Movies`, popM);
    await addPart('series', 'popular_shows', `Popular ${gn.name} — Series`, popS);
    await addPart('movie', 'top_movies', `Top Rated ${gn.name} — Movies`, topM);
    await addPart('series', 'top_shows', `Top Rated ${gn.name} — Series`, topS);

    console.log(`  -> ${gn.name}: ${sources.length} rows`);

    const tileUrl = `${BASE_URL}/assets/${gn.slug}.png?v=${ASSET_V}`;
    const bgUrl = `${BASE_URL}/assets/${gn.slug}-bg.png?v=${ASSET_V}`;
    const meta = {
      id: gn.id,
      type: 'collections',
      name: gn.name,
      description: gn.desc,
      poster: tileUrl,
      landscapePoster: tileUrl,
      background: bgUrl,
      posterShape: 'landscape',
      collection: { layout: 'rows', showAll: false, sources },
    };
    genreCollectionMetas.push(meta);
    await writeJson(`meta/collections/${gn.id}.json`, { meta });
    await sleep(200);
  }
  await writeJson('catalog/collections/genres.json', { metas: genreCollectionMetas });

  // 4. MANIFEST
  const manifest = {
    id: 'dev.mohammedi.streaming-hubs',
    version: '2.0.0',
    name: 'Streaming Hubs',
    description: 'Nuvio-style Streaming Services, Studios, and Genres hubs with Trending, Latest, Popular, and Top Rated rows for AIOStreams.',
    logo: `${BASE_URL}/assets/addon-logo.png`,
    resources: [
      'catalog',
      {
        name: 'meta',
        types: ['collections'],
        idPrefixes: ['sh_'],
      },
    ],
    types: ['collections', 'movie', 'series'],
    idPrefixes: ['sh_'],
    catalogs: [
      { type: 'collections', id: 'streaming-services', name: 'Streaming Services' },
      { type: 'collections', id: 'studios', name: 'Studios' },
      { type: 'collections', id: 'genres', name: 'Genres' },
      ...internalCatalogs,
    ],
  };

  await writeJson('manifest.json', manifest);
  console.log(`\nDONE! Generated 3 Collection Hubs + ${internalCatalogs.length} populated backing catalogs!`);
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
