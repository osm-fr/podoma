/**
 * API main code
 */

const express = require("express");
const cors = require("cors");
const compression = require("compression");
const path = require("path");
const fs = require("fs");
const { projects_including_external, projects } = require("./projects");
const CONFFILE = require("../config.json");
const PCKGE = require("../package.json");
const {
  foldProjects,
  queryParams,
  getMapStyle,
  getBadgesDetails,
  getOsmToUrlMappings,
  getProjectDays,
  cachedFetchJson
} = require("./utils");
const {
  promise_lastUpdate,
  promises_featureCounts,
  promises_featureContribs,
  promises_mappersCounts,
  promises_mappersTeamCounts,
  promises_projectStats,
  promises_projectsSummary
} = require("./stats.js");
const { Pool } = require("pg");
const { I18n } = require("i18n");

const CONFIG = Object.assign(CONFFILE, { package_version: PCKGE.version });

/*
 * Connect to database
 */
const pool = new Pool({
  connectionString: `${process.env.DB_URL}`,
});

/*
 * Internationalization
 */

const i18n = new I18n({
  locales: ["en", "fr", "it"],
  directory: path.join(__dirname, "locales"),
  autoReload: true,
  defaultLocale: "en",
  retryInDefaultLocale: true,
});

const OSMOSE_CACHE_TTL_MS = 1000 * 60 * 60 * 6;

/*
 * Promises management
 */

function processPromises (res) {
  function p(results){
    let toSend = {};
    if (typeof results == "object" && results != null) {
      results.forEach((r) => {
        if (r != null && r.status === "fulfilled") {
          Object.entries(r.value).forEach((e) => {
            toSend[e[0]] = e[1];
          });
        }else if (r != null && r.status === "rejected"){
          console.error(`Promise rejected: ${r.reason}`);
        }
      });
    }
    res.send(toSend);
  }
  return p;
}

/*
* Utils for rendering
*/
function getMetricStyle (delta) {
  if (delta === null) return {};
  if (delta > 0) return { text: "text-success", icon: "fa-arrow-trend-up" };
  if (delta < 0) return { text: "text-warning", icon: "fa-arrow-trend-down" };
  return { text: "text-secondary", icon: "fa-equals" };
}

/*
 * Init API
 */
const app = express();
const port = process.env.PORT || 3000;
app.use(cors());
app.use(compression());
app.use(i18n.init);
app.use(function (req, res, next) {
  res.locals.__ = res.__ = function () {
    return i18n.__.apply(req, arguments);
  };
  next();
});

app.set("view engine", "pug");
app.set("views", __dirname + "/templates");

// Index
app.get("/", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.status(503).render("pages/maintenance");
  }

  const p = foldProjects(projects_including_external);
  const nbProjects =
    (p.current ? p.current.length : 0) +
    (p.next ? p.next.length : 0) +
    (p.past ? p.past.length : 0);

  // One single project
  if (nbProjects === 1) {
    // One currently active project
    if (p.current && p.current.length === 1) {
      res.redirect(`/projects/${p.current.pop().name}`);
    }
    // One next project
    else if (p.next && p.next.length > 0) {
      res.redirect(`/projects/${p.next.pop().name}`);
    }
    // One last project
    else if (p.past && p.past.length > 0) {
      res.redirect(`/projects/${p.past.pop().name}`);
    }
  }
  // Multiple projects
  else if (nbProjects > 1) {
    const allPromises = promises_projectsSummary(pool);
    Promise.allSettled(allPromises).then((results) => {
      let projectsStats = {};
      if (typeof results == "object" && results != null) {
        results.forEach((r) => {
          if (r != null && r.status === "fulfilled") {
            projectsStats = Object.fromEntries(
              r.value.map((pStats) => {
                const { text: featuresText, icon: featuresIcon } = getMetricStyle(pStats.features_delta);
                const { text: mappersText, icon: mappersIcon } = getMetricStyle(pStats.mappers_delta);
                const numberFormat = new Intl.NumberFormat(i18n.getLocale(req));

                return [
                  pStats.project_id,
                  {
                    features: numberFormat.format(pStats.features),
                    features_delta: pStats.features_delta,
                    features_text: featuresText,
                    features_icon: featuresIcon,
                    mappers: numberFormat.format(pStats.mappers),
                    mappers_delta: pStats.mappers_delta,
                    mappers_text: mappersText,
                    mappers_icon: mappersIcon
                  },
                ];
              })
            );
          }else if (r != null && r.status === "rejected"){
            console.error(`Promise rejected: ${r.reason}`);
          }
        });
      }

      res.render(
        "pages/multi_projects",
        Object.assign({
          CONFIG,
          currentProjects: p.current,
          projectsList: p.past.reverse(),
          projectsStats: projectsStats
        }),
      )
    });
  }
  // No projects at all
  else {
    res.redirect("/error/500");
  }
});

// About
app.get("/about", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.status(503).render("pages/maintenance");
  }

  res.render("pages/about", Object.assign({ CONFIG }));
});

// HTTP errors
app.get("/error/:code", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  const httpcode =
    req.params.code && !isNaN(req.params.code) ? parseInt(req.params.code) : 400;
  res.status(httpcode).render("pages/error", { CONFIG, httpcode });
});

// Project page
app.get("/projects/:name", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects_including_external[req.params.name]) {
    return res.redirect("/error/404");
  }

  const p = projects_including_external[req.params.name];
  const all = foldProjects(projects_including_external);
  const toDisplay = all.past
    .reverse()
    .concat(all.current.filter((p) => p.name !== req.params.name));
  const isActive =
    all.current.length > 0 &&
    all.current.some((p) => p.name === req.params.name);
  const isNext =
    all.next && all.next.some((p) => p.name === req.params.name);
  const isHardEnded =
    p.end_date != null &&
    new Date(p.end_date + "T23:59:59Z").getTime() < Date.now();
  
  const RECENT_PAST_DAYS = 30,
    recentPastThreshold = Date.now() - RECENT_PAST_DAYS * 24 * 60 * 60 * 1000;
  const isRecentPast =
    all.past &&
    all.past.length > 0 &&
    all.past.some((p) =>{
      const endDate = p.use_soft_dates && p.soft_end_date || p.end_date;
      return p.name === req.params.name && 
        endDate != null && 
        new Date(endDate + "T23:59:59Z").getTime() >= recentPastThreshold;
    });

  const osmoseItems = [
    ...new Set(
      (p.datasources || [])
        .filter((ds) => ds.source === "osmose" && ds.item)
        .map((ds) => ds.item),
    ),
  ];
  const osmoseUrl =
    osmoseItems.length > 0
      ? `${CONFIG.OSMOSE_URL}/${i18n.getLocale(req)}/map/#item=${encodeURIComponent(osmoseItems.join(","))}`
      : null;
  
  res.render(
    "pages/project",
    Object.assign(
      {
        CONFIG,
        isActive,
        isNext,
        isRecentPast,
        isHardEnded,
        projects: all,
        projectsList: toDisplay,
        projectsStats: null, // Disable activity display
        days: getProjectDays(p),
        osmoseUrl,
      },
      p,
    ),
  );
});

// Project map editor
app.get("/projects/:name/map", async (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const p = projects[req.params.name];
  const all = foldProjects(projects_including_external);
  const isActive =
    all.current.length > 0 &&
    all.current.find((p) => p.name === req.params.name) !== undefined;
  
  // Redirect to project page if hard-ended
  if(p.end_date != null && new Date(p.end_date + "T23:59:59Z").getTime() < Date.now()) {
    return res.redirect("/projects/"+req.params.name);
  }

  const mapstyle = await getMapStyle(p);
  res.render(
    "pages/map",
    Object.assign(
      { CONFIG, isActive, tagToUrl: getOsmToUrlMappings() },
      p,
      mapstyle,
    ),
  );
});

// Project notes list
app.get("/projects/:name/issues", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const p = projects[req.params.name];
  const all = foldProjects(projects_including_external);
  const isActive =
    all.current.length > 0 &&
    all.current.find((p) => p.name === req.params.name) !== undefined;
  res.render("pages/issues", Object.assign({ CONFIG, isActive }, p));
});

// Project statistics
app.get("/projects/:name/stats", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const p = projects[req.params.name];
  const allPromises = promises_projectStats (pool, p)
  const osmUserAuthentified =
    typeof req.query.osm_user === "string" &&
    req.query.osm_user.trim().length > 0;
  const startDate = p.use_soft_dates && p.soft_start_date || p.start_date;
  const daysToKeep = (day) => {
    if (
      Date.now() - new Date(startDate).getTime() <
      1000 * 60 * 60 * 24 * 60
    ) {
      return true;
    } else if (Date.now() - new Date(day).getTime() < 1000 * 60 * 60 * 24) {
      return true;
    } else {
      return day.substring(8, 10) == "01";
    }
  };

  // Fetch Osmose statistics
  allPromises.push(
    Promise.all(
      p.datasources
        .filter((ds) => ds.source === "osmose")
        .map((ds) => {
          const params = {
            item: ds.item,
            class: ds.class,
            start_date: p.start_date,
            country: ds.country,
          };
          return cachedFetchJson(
            `${CONFIG.OSMOSE_URL}/fr/issues/graph.json?${queryParams(params)}`,
            OSMOSE_CACHE_TTL_MS,
          )
            .then((res) => ({
              label: ds.name,
              data: Object.entries(res.data)
                .filter((e) => daysToKeep(e[0]))
                .map((e) => ({ x: e[0], y: e[1] }))
                .sort((a, b) => a.x.localeCompare(b.x)),
              fill: false,
              borderColor: ds.color || "#c62828",
              lineTension: 0,
              yAxisID: "yOsmose",
            }))
            .catch(e => {
              console.error(e);
              return {};
            });
        }),
    ).then((results) => {
      if (
        !results ||
        results.length === 0 ||
        results.filter((r) => r.data && r.data.length > 0).length === 0
      ) {
        return {};
      }

      const nbTasksStart = results
        .map((r) => r.data[0].y)
        .reduce((acc, cur) => acc + cur);
      const nbTasksEnd = results
        .map((r) => r.data[r.data.length - 1].y)
        .reduce((acc, cur) => acc + cur);

      return {
        chart: results,
        tasksSolved:
          nbTasksStart - nbTasksEnd > 0 ? nbTasksStart - nbTasksEnd : undefined,
      };
    }),
  );

  // Fetch notes counts
  if (p.datasources.find((ds) => ds.source === "notes")) {
    allPromises.push(
      pool
        .query(
          `
			SELECT ts, open, closed
			FROM pdm_note_counts
			WHERE project_id = $1
			ORDER BY ts ASC
		`,
          [p.id],
        )
        .then((results) => ({
          chartNotes:
            results.rows.length > 0
              ? [
                  {
                    label: res.__("notes opened"),
                    data: results.rows.map((r) => ({ x: r.ts, y: r.open })),
                    fill: false,
                    borderColor: "#c62828",
                    lineTension: 0,
                  },
                  {
                    label: res.__("resolved"),
                    data: results.rows.map((r) => ({ x: r.ts, y: r.closed })),
                    fill: false,
                    borderColor: "#388E3C",
                    lineTension: 0,
                  },
                ]
              : null,
          statClosedNotes:
            results.rows.length > 0
              ? results.rows[results.rows.length - 1].closed >
                results.rows[results.rows.length - 1].open
                ? results.rows[results.rows.length - 1].closed
                : (
                    (results.rows[results.rows.length - 1].closed /
                      results.rows[results.rows.length - 1].open) *
                    100
                  ).toFixed(0) + "%"
              : "0",
          openedNotes:
            results.rows.length > 0 &&
            results.rows[results.rows.length - 1].open,
        })),
    );
  }

  // Fetch user statistics from DB
  if (osmUserAuthentified){
    allPromises.push(
      pool
        .query(`SELECT * FROM pdm_leaderboard WHERE project = $1 ORDER BY pos`, [
          req.params.name,
        ])
        .then((results) => ({
          leaderboard: results.rows.map(r => {
            r.username = r.username.replaceAll("%20%", " ");
            return r;
          }),
        })),
    );
  }

  // Fetch tags statistics
  allPromises.push(
    pool
      .query(
        `
		SELECT k, COUNT(*) AS amount
		FROM (
			SELECT json_object_keys(tags) AS k
			FROM pdm_project_${req.params.name.split("_").pop()}
		) a
		GROUP BY k
		ORDER BY COUNT(*) desc;`,
      )
      .then((results) => {
        const d = results.rows.filter(
          (r) => r.amount >= results.rows[0].amount / 10,
        );
        return {
          chartKeys: {
            labels: d.map((r) => r.k),
            datasets: [
              {
                label: res.__("Number of objects per key"),
                data: d.map((r) => r.amount),
                fill: false,
                backgroundColor: "#1E88E5",
              },
            ],
          },
        };
      }),
  );

  Promise.allSettled(allPromises).then((results) => {
    let toSend = {};
    if (typeof results == "object" && results != null) {
      results.forEach((r) => {
        if (r != null && r.status === "fulfilled") {
          Object.entries(r.value).forEach((e) => {
            // Localize every chart label
            if (e[0] == "chart") {
              e[1].map(chart => {
                chart.label = res.__(chart.label);
              })
            }

            // Combine outputs
            if (!toSend[e[0]]) {
              toSend[e[0]] = e[1];
            } else if (["chart", "current", "daily", "past"].includes(e[0])) {
              if (toSend[e[0]] instanceof Array){
                toSend[e[0]] = toSend[e[0]].concat(e[1]);
              }else if (toSend[e[0]] instanceof Object){
                toSend[e[0]] = Object.assign(toSend[e[0]], e[1]);
              }
            }
          });
        }else if (r != null && r.status === "rejected"){
          console.error(`Promise rejected: ${r.reason}`);
        }
      });
    }
    res.send(toSend);
  });
});

// Feature counts
app.get("/projects/:name/counts", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_featureCounts (pool, projects[req.params.name], null);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Feature counts per boundary
app.get("/projects/:name/counts/boundary/:boundary", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name] || !req.params.boundary) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_featureCounts(pool, projects[req.params.name], req.params.boundary);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Feature contribution
app.get("/projects/:name/contrib", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_featureContribs (pool, projects[req.params.name], null, null);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Feature contribution for a team
app.get("/projects/:name/contrib/team/:team", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_featureContribs (pool, projects[req.params.name], req.params.team, null);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Feature contribution for a mapper
app.get("/projects/:name/contrib/mapper/:user", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_featureContribs (pool, projects[req.params.name], null, req.params.user);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Mappers counts
app.get("/projects/:name/mappers", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_mappersCounts (pool, projects[req.params.name], null);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Mapper counts per boundary
app.get("/projects/:name/mappers/boundary/:boundary", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name] || !req.params.boundary) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_mappersCounts (pool, projects[req.params.name], req.params.boundary);

  Promise.allSettled(allPromises).then(processPromises(res));
});

// Mapper counts for a team
app.get("/projects/:name/mappers/team/:team", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name || !projects[req.params.name] || !req.params.boundary) {
    return res.redirect("/error/404");
  }

  const allPromises = promises_mappersTeamCounts (pool, projects[req.params.name], req.params.team)

  Promise.allSettled(allPromises).then(processPromises(res));
});

// User contributions
app.post("/projects/:name/contribute/:userid", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  // Check project is active
  const all = foldProjects(projects_including_external);
  if (
    !req.params.name ||
    !projects[req.params.name] ||
    all.current.length < 1 ||
    all.current.find((p) => p.name === req.params.name) === undefined
  ) {
    return res.redirect("/error/400");
  }

  // Check userid seem valid
  if (
    !req.params.userid ||
    !/^\d+$/.test(req.params.userid) ||
    typeof req.query.username !== "string" ||
    req.query.username.trim().length === 0
  ) {
    return res.redirect("/error/400");
  }

  // Check type of contribution
  if (
    !req.query.type ||
    !["add", "edit", "delete", "note"].includes(req.query.type)
  ) {
    return res.redirect("/error/400");
  }
  const p = projects[req.params.name];

  // Update user name in DB
  pool
    .query(
      "INSERT INTO pdm_user_names(userid, username) VALUES ($1, $2) ON CONFLICT (userid) DO UPDATE SET username = EXCLUDED.username",
      [req.params.userid, req.query.username],
    )
    .then((r1) => {
      // Get badges before edit
      pool
        .query("SELECT * FROM pdm_get_badges($1, $2)", [
          req.params.name,
          req.params.userid,
        ])
        .then((r2) => {
          const badgesBefore = r2.rows;

          // Insert contribution (will be deleted and re-inserted at next project update)
          pool
            .query(
              "WITH points AS (SELECT pts FROM pdm_projects_points WHERE project_id=$1 AND contrib=$3) INSERT INTO pdm_user_contribs(project, userid, ts, contribution, verified, points) VALUES (SELECT $1, $2, current_timestamp, $3, false, pts FROM points)",
              [p.id, req.params.userid, req.query.type],
            )
            .then((r3) => {
              // Get badges after contribution
              pool
                .query("SELECT * FROM pdm_get_badges($1, $2)", [
                  req.params.name,
                  req.params.userid,
                ])
                .then((r4) => {
                  const badgesAfter = r4.rows;
                  const badgesForDisplay = badgesAfter.filter((b) => {
                    const badgeInBefore = badgesBefore.find(
                      (b2) => b.id === b2.id,
                    );
                    return (
                      !badgeInBefore ||
                      !b.acquired ||
                      badgeInBefore.acquired !== b.acquired
                    );
                  });
                  res.send({ badges: badgesForDisplay });
                })
                .catch((e) => {
                  res.redirect("/error/500");
                });
            })
            .catch((e) => {
              res.redirect("/error/500");
            });
        })
        .catch((e) => {
          res.redirect("/error/500");
        });
    })
    .catch((e) => {
      res.redirect("/error/500");
    });
});

// Add OSM feature to compare exclusion list
app.post("/projects/:name/ignore/:osmtype/:osmid", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  // Check project exists
  if (!req.params.name || !projects[req.params.name]) {
    return res.redirect("/error/404");
  }
  // Check OSM ID
  if (
    !req.params.osmtype ||
    !["node", "way", "relation"].includes(req.params.osmtype) ||
    !req.params.osmid ||
    !/^\d+$/.test(req.params.osmid)
  ) {
    return res.redirect("/error/400");
  }

  const p = projects[req.params.name];

  pool
    .query(
      "INSERT INTO pdm_compare_exclusions(project_id, osm_id, userid) VALUES ($1, $2, $3) ON CONFLICT (project_id, osm_id) DO UPDATE SET ts = current_timestamp, userid = $3",
      [
        p.id,
        req.params.osmtype + "/" + req.params.osmid,
        req.query.user_id,
      ],
    )
    .then(() => {
      res.send();
    })
    .catch((e) => {
      res.redirect("/error/500");
    });
});

// User page
app.get("/users/:name", (req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }

  if (!req.params.name) {
    return res.redirect("/error/404");
  }

  const normalizedUsername = req.params.name.replaceAll("%20%", " ");

  // Find user in database (supports both OPL "%20%"-encoded and plain-space names)
  pool
    .query(
      `SELECT userid FROM pdm_user_names WHERE username = $1 OR username = $2`,
      [normalizedUsername, normalizedUsername.replaceAll(" ", "%20%")],
    )
    .then((res1) => {
      if (res1.rows.length === 1) {
        const userid = res1.rows[0].userid;

        // Fetch badges
        const sql = Object.entries(projects_including_external)
          .map(
            (e) =>
              `SELECT '${e[0]}' AS project, * FROM pdm_get_badges('${e[0]}', $1)`,
          )
          .concat([
            `SELECT 'meta' AS project, * FROM pdm_get_badges('meta', $1)`,
          ])
          .join(" UNION ALL ");

        pool
          .query(sql, [userid])
          .then((res2) => {
            res.render("pages/user", {
              CONFIG,
              username: normalizedUsername,
              userid,
              badges: getBadgesDetails(projects, res2.rows),
            });
          })
          .catch((e) => {
            console.error("Error fetching badges:", e);
            res.redirect("/error/500");
          });
      } else {
        res.redirect("/error/404");
      }
    })
    .catch((e) => {
      console.error("Error fetching user ID:", e);
      res.redirect("/error/500");
    });
});

// Documentation
["README.md", "docs/DEVELOP.md", "docs/CONTRIBUTE.md", "LICENSE.txt"].forEach((file) => {
  app.get(`/${file}`, (req, res) => {
    res.sendFile(path.join(__dirname, "..", file));
  });
});

// Images
app.use("/images", express.static(__dirname + "/images"));
app.use("/website/images", express.static(__dirname + "/images"));

// Static content
fs.readdirSync(path.join(__dirname, "static")).forEach((file) => {
  app.get(`/${file}`, (req, res) => {
    if (file === "manifest.webmanifest") {
      res.contentType("application/manifest+json");
    }
    res.sendFile(path.join(__dirname, "static", file));
  });
});

// Libraries
const authorized = {
  bootstrap: { "bootstrap.css": "dist/css/bootstrap.min.css" },
  "bootstrap.native": { "bootstrap.js": "dist/bootstrap-native.min.js" },
  "chart.js": {
    "chart.js": "dist/chart.umd.js",
  },
  "chartjs-adapter-moment": {
    "chartjs-adapter-moment.js": "dist/chartjs-adapter-moment.min.js",
  },
  "chartjs-plugin-annotation": {
    "annotation.js": "dist/chartjs-plugin-annotation.min.js",
  },
  "hammerjs": {
    "hammer.js": "hammer.min.js",
  },
  "chartjs-plugin-zoom": {
    "zoom.js": "dist/chartjs-plugin-zoom.min.js",
  },
  "maplibre-gl": {
    "maplibre-gl.mjs": "dist/maplibre-gl.mjs",
    "maplibre-gl-worker.mjs": "dist/maplibre-gl-worker.mjs",
    "maplibre-gl-shared.mjs": "dist/maplibre-gl-shared.mjs",
    "maplibre-gl.css": "dist/maplibre-gl.css",
  },
  "mapillary-js": {
    "mapillary.js": "dist/mapillary.js",
    "mapillary.css": "dist/mapillary.css",
  },
  "moment": {
    "moment.js": "moment.js"
  },
  "osm-auth": { "osmauth.js": "dist/osm-auth.iife.js" },
  "osm-request": { "osmrequest.js": "dist/OsmRequest.js" },
  "swiped-events": { "swiped-events.js": "dist/swiped-events.min.js" },
  wordcloud: { "wordcloud.js": "src/wordcloud2.js" },
};

app.get("/lib/:modname/:file", (req, res) => {
  if (!req.params.modname || !req.params.file) {
    return res.status(400).send("Missing parameters");
  } else if (
    req.params.modname.startsWith("@")
  ) {
    req.params.modname = req.params.modname.replace("_", "/");
    if(
      !authorized[req.params.modname] ||
      !authorized[req.params.modname][req.params.file]
    ) {
      return res.status(404).send("File not found");
    }
  } else if (
    !authorized[req.params.modname] ||
    !authorized[req.params.modname][req.params.file]
  ) {
    return res.status(404).send("File not found");
  }

  const options = {
    root: path.join(__dirname, "../node_modules"),
    dotfiles: "deny",
    headers: {
      "x-timestamp": Date.now(),
      "x-sent": true,
    },
  };

  const fileName = `${req.params.modname}/${authorized[req.params.modname][req.params.file]}`;
  res.sendFile(fileName, options, (err) => {
    if (err) {
      res.status(err.status ? err.status : 500).end();
    }
  });
});

app.use(
  "/lib/fontawesome",
  express.static(
    path.join(__dirname, "../node_modules/@fortawesome/fontawesome-free"),
  ),
);

app.use(
  "/lib/@panoramax_web-viewer/static/",
  express.static(
    path.join(__dirname, "../node_modules/@panoramax/web-viewer/build/static"),
  ),
);

// 404
app.use((req, res) => {
  if (CONFIG.MAINTENANCE_MODE === true) {
    return res.redirect("/");
  }
  res.redirect("/error/404");
});

// Start
pool
  .query("SELECT version()")
  .then(() => {
    app.listen(port, () => {
      console.log("API started on port: " + port);
    });
  })
  .catch((e) => {
    console.error("Can't connect to database :", e.message);
  });
