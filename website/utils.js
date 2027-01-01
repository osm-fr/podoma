const CONFIG = require('../config.json');
const fetch = require('node-fetch').default;
const tag2link = require('tag2link');

function getFallbackStyle() {
	return {
		version: 8,
		name: "Podoma fallback style",
		sources: {
			osm: {
				type: "raster",
				tiles: [ "https://tile.openstreetmap.org/{z}/{x}/{y}.png" ],
				maxzoom: 19,
				tileSize: 256,
				attribution: "<a href='https://www.openstreetmap.org/copyright'>&copy; OpenStreetMap</a>"
			}
		},
		layers: [{
			id: "osm_base",
			source: "osm",
			type: "raster"
		}]
	};
}

function flatten(array) {
	if(array.length == 0)
		return array;
	else if(Array.isArray(array[0]))
		return flatten(array[0]).concat(flatten(array.slice(1)));
	else
		return [array[0]].concat(flatten(array.slice(1)));
}

let filterDatasource = (obj = {}) => {
	const authorized = ["minzoom", "maxzoom", "tiles", "tileSize", "layers", "data"];
	const out = {};

	Object.entries(obj).forEach(e => {
		if(authorized.includes(e[0]) && e[1] !== undefined && e[1] !== null) {
			out[e[0]] = e[1];
		}
	});

	return out;
};

// Get current+past projects
exports.foldProjects = (projects) => {
	const prjs = { past: [], current: [], next: [] };
	Object.values(projects).forEach(project => {
		const slug = project.name.split("_").pop();

		// When use_soft_dates is enabled for the project, prefer soft dates over hard dates
		const startDate = (project.use_soft_dates && project.soft_start_date) || project.start_date;
		const endDate = (project.use_soft_dates && project.soft_end_date) || project.end_date;

		// Check dates
		if(new Date(startDate).getTime() <= Date.now() && ((endDate == null && project.soft_end_date == null) || Date.now() <= new Date(endDate+"T23:59:59Z").getTime() || Date.now() <= new Date(project.soft_end_date+"T23:59:59Z").getTime())) {
			prjs.current.push(project);
		}
		else if(Date.now() <= new Date(startDate).getTime()) {
			prjs.next.push(project);
		}
		else if(
			(endDate != null && new Date(endDate+"T23:59:59Z").getTime() < Date.now())
			|| (endDate == null && project.soft_end_date != null && new Date(project.soft_end_date+"T23:59:59Z").getTime() < Date.now())
		) {
			prjs.past.push({
				id: project.id,
				name: project.name,
				slug: slug,
				icon: `/images/badges/${slug}.svg`,
				title: project.title,
				month: project.month,
				end_date: project.end_date,
			});
		}else{
			crossOriginIsolated.error(`Unable to fold project ${slug}. Please check start_date or end_date.`);
		}
	});
	return prjs;
};

// Object into URL parameters
exports.queryParams = (obj) => {
	return Object.entries(obj)
		.filter(e => e[0] && e[1])
		.map(e => e[0]+"="+encodeURIComponent(e[1])).join("&");
};

// Map style JSON
exports.getMapStyle = (p) => {
	return fetch(CONFIG.VECT_STYLE, { headers: { "Origin": CONFIG.WEBSITE_URL } })
	.then(res => res.ok ? res.json() : getFallbackStyle())
	.then(style => {
		const legend = [];
		let vectorMinZoom;
		let sources = {};
		let layers = [];
		const updateVectorMinZoom = val => { vectorMinZoom = !isNaN(parseFloat(val)) ? Math.min(vectorMinZoom === undefined ? 50 : vectorMinZoom, parseFloat(val)) : vectorMinZoom; }

		if(p) {
			const circlePaint = {
				"circle-color": "white",
				"circle-stroke-opacity": [ "interpolate", ["linear"], ["zoom"], 7, 0, 7.5, 1 ],
				"circle-opacity": [ "interpolate", ["linear"], ["zoom"], 7, 0, 7.5, 1 ],
				"circle-radius": [
					"interpolate",
					["linear"],
					["zoom"],
					7, 2,
					11, 3,
					19, 7
				],
				"circle-stroke-width": [
					"interpolate",
					["linear"],
					["zoom"],
					7, 2,
					11, 3,
					19, 7
				]
			};

			// Source backgrounds
			p.datasources
			.filter(ds => "background" === ds.source)
			.forEach((ds, dsid) => {
				const id = `${ds.source}_${dsid}`;

				sources[id] = Object.assign({}, filterDatasource(ds));

				if(ds.tiles === "mapillary") {
					sources[id].tiles = [ "https://tiles.mapillary.com/maps/vtp/mly1_computed_public/2/{z}/{x}/{y}?access_token="+CONFIG.MAPILLARY_API_KEY ];
					sources[id].type = "vector";
					sources[id].minzoom = 14;
					sources[id].maxzoom = 14;
					sources[id].tileSize = 512;

					layers.push({
						id: id,
						type: "circle",
						source: id,
						"source-layer": "image",
						paint: {
							"circle-color": "rgb(53, 175, 109)",
							"circle-radius": ["interpolate", ["linear"], ["zoom"], 15, 2, 17, 6],
							"circle-opacity": ["interpolate", ["linear"], ["zoom"], 15, 0, 15.3, ["case", ["all",
								[">=", ["get","captured_at"], Date.now()-3*365*24*60*60*1000],
								[">=", ["get", "quality_score"], 3]],
							1, 0]]
						},
						layout: { visibility: "none" }
					});

					legend.push({ media: "raster", color: "rgb(53, 175, 109)", label: ds.name, layerId: id, icon: ds.icon });
				}
				else if(ds.tiles === "panoramax") {
					sources[id].tiles = [ CONFIG.PANORAMAX_URL+"/api/map/{z}/{x}/{y}.mvt" ];
					sources[id].type = "vector";
					sources[id].minzoom = 15;
					sources[id].maxzoom = 15;

					layers.push({
						id: id,
						source: id,
						"source-layer": "pictures",
						type: "circle",
						paint: {
							"circle-color": "#4527A0",
							"circle-radius": ["interpolate", ["linear"], ["zoom"], 15, 2, 17, 6],
							"circle-opacity": ["interpolate", ["linear"], ["zoom"], 15, 0, 15.3, 1],
							"circle-stroke-color": "#ffffff",
							"circle-stroke-width": ["interpolate", ["linear"], ["zoom"], 15, 0, 17, 2]
						},
						layout: { visibility: "none" }
					});

					legend.push({ media: "raster", color: "#4527A0", label: ds.name, layerId: id, icon: ds.icon });
				}
				else {
					sources[id].type = "raster";

					// Default minzoom values if not specified
					if (!sources[id].minzoom) {
						sources[id].minzoom = 2
					}

					// Default maxzoom values if not specified
					if (!sources[id].maxzoom) {
						sources[id].maxzoom = 19
					}

					// Default tileSize values if not specified
					if (!sources[id].tileSize) {
						sources[id].tileSize = 256
					}

					layers.push({
						id: id,
						source: id,
						type: "raster",
						layout: { visibility: "none" }
					});

					legend.push({ media: "raster", color:null, label: ds.name, layerId: id, icon: ds.icon });
				}
			});

			// Source osm-extra
			p.datasources
			.filter(ds => "osm-extra" === ds.source)
			.forEach((ds, dsid) => {
				const id = `${ds.source}_${dsid}`;
				const color = ds.color || "gray";
				const layer = ds.layer || `public.pdm_project_${p.slug}`;

				sources[id] = Object.assign({
					tiles: [ `${CONFIG.PDM_TILES_URL}/${layer}/{z}/{x}/{y}.mvt` ],
					layers: [ layer ],
					minzoom: 9,
					maxzoom: 14
				}, filterDatasource(ds));
				sources[id].type = "vector";
				updateVectorMinZoom(sources[id].minzoom);

				layers.push({
					id: id,
					source: id,
					type: "circle",
					"source-layer": sources[id].layers[0],
					paint: {
						"circle-color": color,
						"circle-opacity": [ "interpolate", ["linear"], ["zoom"], 9, 0, 10, 1 ],
						"circle-radius": [ "interpolate", ["linear"], ["zoom"], 9, 2, 11, 3, 13, 5, 19, 12 ]
					}
				});

				legend.push({ media: "vector", color, label: ds.name, layerId: id });
			});

			// Source OSM Compare
			p.datasources
			.filter(ds => "osm-compare" === ds.source)
			.forEach((ds, dsid) => {
				const id = `${ds.source}_${dsid}`;
				const color = ds.color || "#FF7043"; // Orange
				const layer = `public.pdm_project_${p.slug}_compare_tiles_filtered`;

				sources[id] = Object.assign({
					tiles: [ `${CONFIG.PDM_TILES_URL}/${layer}/{z}/{x}/{y}.mvt` ],
					layers: [ layer ],
					minzoom: 9,
					maxzoom: 14
				}, filterDatasource(ds));
				sources[id].type = "vector";
				updateVectorMinZoom(sources[id].minzoom);

				layers.push({
					id: id,
					source: id,
					type: "circle",
					"source-layer": sources[id].layers[0],
					paint: {
						"circle-color": color,
						"circle-opacity": [ "interpolate", ["linear"], ["zoom"], 9, 0, 10, 1 ],
						"circle-radius": [ "interpolate", ["linear"], ["zoom"], 9, 2, 11, 3, 13, 5, 19, 12 ]
					}
				});

				legend.push({ media: "vector", color, label: ds.name, layerId: id });
			});

			// Source osm
			p.datasources
			.filter(ds => "osm" === ds.source)
			.forEach((ds, dsid) => {
				const id = `${ds.source}_${dsid}`;
				const color = ds.color || "#2E7D32"; // Green
				const layer = `public.pdm_project_${p.slug}`;

				sources[id] = Object.assign({
					tiles: [ `${CONFIG.PDM_TILES_URL}/${layer}/{z}/{x}/{y}.mvt` ],
					layers: [ layer ],
					minzoom: 7,
					maxzoom: 14
				}, filterDatasource(ds));
				sources[id].type = "vector";
				updateVectorMinZoom(sources[id].minzoom);

				layers.push({
					id: id,
					source: id,
					type: "circle",
					"source-layer": sources[id].layers[0],
					paint: Object.assign({ "circle-stroke-color": color }, circlePaint)
				});

				legend.push({ media: "vector", color, label: ds.name, layerId: id });
			});

			// Source osmose
			p.datasources
			.filter(ds => ds.source === "osmose")
			.forEach(ds => {
				const id = `${ds.source}_${ds.item}_${ds.class || "all"}`;
				const params = { item: ds.item, class: ds.class, country: ds.country };
				const color = ds.color || "#b71c1c"; // Red

				sources[id] = Object.assign({
					tiles: [ `${CONFIG.OSMOSE_URL}/api/0.3/issues/{z}/{x}/{y}.mvt?${exports.queryParams(params)}` ],
					layers: [ "issues" ],
					minzoom: 7,
					maxzoom: 18
				}, filterDatasource(ds));
				sources[id].type = "vector";
				updateVectorMinZoom(sources[id].minzoom);

				layers.push({
					id: id,
					source: id,
					type: "circle",
					"source-layer": sources[id].layers[0],
					paint: Object.assign({ "circle-stroke-color": color }, circlePaint)
				});

				legend.push({ media: "vector", color, label: ds.name, layerId: id });
			});

			// Source notes
			p.datasources
			.filter(ds => ds.source === "notes")
			.forEach((ds, dsid) => {
				const id = `${ds.source}_${dsid}`;
				const color = ds.color || "#01579B"; // Blue
				sources[id] = Object.assign({
					data: { type: "FeatureCollection", features: [] }
				}, filterDatasource(ds));
				sources[id].type = "geojson";

				layers.push({
					id: id,
					source: id,
					type: "circle",
					paint: Object.assign({ "circle-stroke-color": color }, circlePaint)
				});

				legend.push({ media: "vector", color, label: ds.name, layerId: id });
			});
		}

		style.sources = Object.assign(style.sources, sources);
		style.layers = style.layers.concat(layers);

		return {
			mapstyle: style,
			minZoom: vectorMinZoom === undefined ? 7 : vectorMinZoom,
			legend: legend.reverse(),
			pdmSources: Object.keys(sources)
		};
	});
};

// Map style JSON for statistics
exports.getMapStatsStyle = (p, prjDeltaPerLevel, dailyDeltaPerLevel) => {
	return fetch(CONFIG.VECT_STYLE, { headers: { "Origin": CONFIG.WEBSITE_URL } })
	.then(res => res.ok ? res.json() : getFallbackStyle())
	.then(style => {
		let symbolColors = {
			"-1": "#92374b",
			"0": "#737373",
			"1": "#1c7940"
		};
		let deltaColors = {
			"-1": "#DF0000",
			"0": "#808080",
			"1": "#24b424"
		};
		// Always gap admin levels by 0.2
		let adminZooms = {
			"2":[0.1,3.9],
			"4":[4.1, 5.4],
			"6":[5.6, 7.9],
			"8":[8.1]
		};
		let maxSizes = {
			"2": 20,
			"4": 30,
			"6": 35,
			"8": 40
		}
		let sources = {};
		let layers = [];
		let legend = {};

		if(p && p.statistics && p.statistics.count) {
			let circleColors = ["case", ['<', ["get", "delta_project"], 0], symbolColors["-1"], ['==', ["get", "delta_project"], 0], symbolColors["0"], ['>', ["get", "delta_project"], 0], symbolColors["1"]];
			let circlesRadius = ["match", ["get", "admin_level"]];
			let circlesStrokeColor = ["match", ["get", "admin_level"]];
			let circlesStrokeWidth = ["match", ["get", "admin_level"]];
			let condOpacity = ["interpolate", ["linear"], ["zoom"]];
			let oldZLevel = null;
			let minRadius = 3;

			Object.keys(adminZooms).forEach(adminLevel => {
				let admLvl = parseInt(adminLevel);

				if (prjDeltaPerLevel.hasOwnProperty(adminLevel)){
					let minDelta = Math.min(1, prjDeltaPerLevel[adminLevel].max);
					let deltaMinSign = prjDeltaPerLevel[adminLevel].min != 0 ? prjDeltaPerLevel[adminLevel].min / Math.abs(prjDeltaPerLevel[adminLevel].min) : 0;
					let deltaMaxSign = prjDeltaPerLevel[adminLevel].max != 0 ? prjDeltaPerLevel[adminLevel].max / Math.abs(prjDeltaPerLevel[adminLevel].max) : 0;
					legend[adminLevel] = {
						minSize: minRadius,
						prjDeltaMin: prjDeltaPerLevel[adminLevel].min,
						prjDeltaMinColor: symbolColors[deltaMinSign],
						prjDeltaMax: prjDeltaPerLevel[adminLevel].max,
						prjDeltaMaxColor: symbolColors[deltaMaxSign],
						dailyDeltaMin: 0,
						dailyDeltaMinColor: deltaColors["0"],
						dailyDeltaMax: 0,
						dailyDeltaMaxColor: deltaColors["0"],
						maxSize: maxSizes[adminLevel],
						maxBoundary: prjDeltaPerLevel[adminLevel].boundary,
						zoomRange: adminZooms[adminLevel]
					};

					if (minDelta < prjDeltaPerLevel[adminLevel].max){
						circlesRadius.push(admLvl);
						circlesRadius.push(["interpolate", ["linear"], ["abs", ["get", "delta_project"]], 0, minRadius, minDelta, minRadius, parseInt(prjDeltaPerLevel[adminLevel].max), maxSizes[adminLevel]]);
						let actualZoomRange = adminZooms[adminLevel];

						if (oldZLevel != null){
							condOpacity.push(oldZLevel+0.1);
							condOpacity.push(0);
						}else{
							actualZoomRange[0] = 0;
						}
						for (zLevel of adminZooms[adminLevel]){
							condOpacity.push(zLevel, ["case", ["==", ["get", "admin_level"], admLvl], 1, 0 ]);
							oldZLevel = zLevel;
						}
						legend[adminLevel].zoomRange = actualZoomRange;
					}
				}
				if (dailyDeltaPerLevel.hasOwnProperty(adminLevel)){
					let dailyDeltaMin = parseInt(dailyDeltaPerLevel[adminLevel][0]);
					let dailyDeltaMax = parseInt(dailyDeltaPerLevel[adminLevel][1]);
					let dailyDeltaMinSign = dailyDeltaMin != 0 ? dailyDeltaMin / Math.abs(dailyDeltaMin) : 0;
					let dailyDeltaMaxSign = dailyDeltaMax != 0 ? dailyDeltaMax / Math.abs(dailyDeltaMax) : 0;

					legend[adminLevel].dailyDeltaMin = dailyDeltaMin;
					legend[adminLevel].dailyDeltaMinColor = deltaColors[dailyDeltaMinSign];
					legend[adminLevel].dailyDeltaMax = dailyDeltaMax;
					legend[adminLevel].dailyDeltaMaxColor = deltaColors[dailyDeltaMaxSign];

					if (dailyDeltaMin < 0 || dailyDeltaMax > 0){
						let strWidthInterpolate = ["interpolate", ["linear"], ["get", "delta_daily"]];
						let strColorInterpolate = ["interpolate", ["linear"], ["get", "delta_daily"]];

						strWidthInterpolate.push(Math.min(-3, dailyDeltaMin), 4);
						strColorInterpolate.push(Math.min(-3, dailyDeltaMin), deltaColors["-1"]);
						strWidthInterpolate.push(-1, 1.5);
						strColorInterpolate.push(-1, "#FFFFFF");
						strWidthInterpolate.push(0, 1.5);
						strColorInterpolate.push(0, deltaColors["0"]);
						strWidthInterpolate.push(1, 1.5);
						strColorInterpolate.push(1, "#FFFFFF");
						strWidthInterpolate.push(Math.max(3, dailyDeltaMax), 4);
						strColorInterpolate.push(Math.max(3, dailyDeltaMax), deltaColors["1"]);

						circlesStrokeWidth.push(admLvl);
						circlesStrokeWidth.push(strWidthInterpolate);
						circlesStrokeColor.push(admLvl);
						circlesStrokeColor.push(strColorInterpolate);
					}
				}
			});
			circlesRadius.push(0);
			circleColors.push ("#999999");
			circlesStrokeWidth.push(1.5);
			circlesStrokeColor.push ("#FFFFFF");

			// Source stats
			p.datasources
			.filter(ds => "stats" === ds.source)
			.forEach((ds, dsid) => {
				const id = `${ds.source}_${dsid}`;
				let layer = ds.layer ? ds.layer : "public.pdm_boundary_project_tiles";

				sources[id] = Object.assign({
					tiles: [ `${CONFIG.PDM_TILES_URL}/${layer}/{z}/{x}/{y}.mvt?prjid=${p.id}` ],
					layers: [ layer ],
					minzoom: 2,
					maxzoom: 14
				}, filterDatasource(ds));
				sources[id].type = "vector";

				layers.push({
					id: id,
					source: id,
					type: "circle",
					"source-layer": sources[id].layers[0],
					layout: {
						"circle-sort-key": ["-", ["get", "nb"]]
					},
					paint: {
						"circle-stroke-color": circlesStrokeColor,
						"circle-stroke-width": circlesStrokeWidth,
						"circle-stroke-opacity": condOpacity,
						"circle-color": circleColors,
						"circle-opacity": condOpacity,
						"circle-radius": circlesRadius
					}
				});
			});
		}

		style.sources = Object.assign(style.sources, sources);
		style.layers = style.layers.concat(layers);

		return { legend, style };
	});
};

// Get badges description
exports.getBadgesDetails = (projects, badgesRows) => {
	const badges = { "meta": { project: { name: "General", image: "/images/favicon.svg" }, badges: [] } };
	badgesRows.forEach(row => {
		if(!badges[row.project]) {
			badges[row.project] = {
				project: { name: projects[row.project].title, date: projects[row.project].month, image: projects[row.project].icon },
				badges: [{ id: row.project.split("_").pop(), name: "Participated", description: "They have participated to the project", acquired: true, progress: 100 }]
			};
		}

		if(row.project === "meta" || row.acquired) {
			badges[row.project].badges.push(row);
			return;
		}

		// Badges still in progress are only shown while the project is running.
		// When use_soft_dates is enabled for the project, prefer soft dates over hard dates
		const startDate = (projects[row.project].use_soft_dates && projects[row.project].soft_start_date) || projects[row.project].start_date;
		const endDate = (projects[row.project].use_soft_dates && projects[row.project].soft_end_date) || projects[row.project].end_date;

		if(new Date(startDate).getTime() <= Date.now() && (endDate == null || Date.now() <= new Date(endDate).getTime())) {
			badges[row.project].badges.push(row);
		}
	});

	// Meta badges
	if(Object.keys(badges).length - 1 === Object.keys(projects).length) {
		badges.meta.badges.push({ id: "all", name: "Always present", description: "They have participated to all the projects", acquired: true, progress: 100 });
	}
	if(badges.meta.badges.length === 0) {
		delete badges.meta;
	}

	return badges;
};

// List of OSM tags -> URL mappings
exports.getOsmToUrlMappings = () => {
	const res = { "website": "$1", "contact:website": "$1" };
	const hasPreferred = tag2link.filter(t => t.rank === "preferred").map(t => t.key.substring(4));
	hasPreferred.push("website");
	hasPreferred.push("contact:website");

	tag2link
	.filter(t => t.rank !== "deprecated")
	.forEach(t => {
		const osmKey = t.key.substring(4);
		if(hasPreferred.includes(osmKey)) {
			if(t.rank === "preferred") {
				res[osmKey] = t.url;
			}
		}
		else if(Array.isArray(res[osmKey])) {
			res[osmKey].push(t.url);
		}
		else if(typeof res[osmKey] === "string") {
			const oldStr = res[osmKey];
			res[osmKey] = [ oldStr, t.url ];
		}
		else {
			res[osmKey] = t.url;
		}
	});

	return res;
};

// List of dates since project start until today
exports.getProjectDays = (project) => {
	const days = [];
	const start = new Date(project.start_date);
	let end = new Date();
	const summarize = end.getTime() - start.getTime() > 1000*60*60*24*60;

	for(let dt = new Date(start); dt.getTime() <= end.getTime(); dt.setTime(dt.getTime() + 1000*60*60*24)) {
		if(!summarize || end.getTime() - dt.getTime() < 1000*60*60*24 || new Date(dt).toISOString().split("T")[0].substring(8,10) === "01") {
			days.push(new Date(dt).toISOString().split("T")[0]);
		}
	}

	return days;
};

const fetchCache = new Map();

/**
 * Caches the parsed JSON of plain GET requests.
 * Uses the URL as key (so only use for URLs whose response depends on nothing else, e.g. no custom headers).
 * The in-flight promise is stored so concurrent requests share a single fetch.
 * Failures are not cached. Expired entries are pruned on each new fetch.
 */
exports.cachedFetchJson = (url, ttlMs) => {
	const now = Date.now();
	const cached = fetchCache.get(url);
	if(cached && cached.expires > now) {
		return cached.promise;
	}

	for(const [key, entry] of fetchCache) {
		if(entry.expires <= now) {
			fetchCache.delete(key);
		}
	}

	const promise = fetch(url)
		.then(res => {
			if(!res.ok) {
				throw new Error(`Request failed (HTTP ${res.status}): ${url}`);
			}
			return res.json();
		})
		.catch(e => {
			if(fetchCache.get(url)?.promise === promise) {
				fetchCache.delete(url);
			}
			throw e;
		});

	fetchCache.set(url, { promise, expires: now + ttlMs });
	return promise;
};
