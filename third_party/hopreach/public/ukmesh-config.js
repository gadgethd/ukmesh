// Public UK Mesh workspace configuration. All data comes from the website.
(function () {
  const embedded = window.self !== window.top && new URLSearchParams(location.search).get("embed") === "1";
  if (embedded) document.documentElement.classList.add("ukmesh-embed");

  window.HOPREACH_CONFIG = {
    ukmesh: true,
    siteName: "HopReach",
    siteSubtitle: "Terrain-aware coverage and repeater planning",
    mapCenter: [54.5, -3.5],
    mapZoom: 6,
    dataUrl: "/api/hopreach/repeaters",
    metaUrl: "/tools/hopreach/data/meta.json",
    progressUrl: "/tools/hopreach/data/progress.json",
    tilesBase: "/tools/hopreach/data/",
    observationApi: "/api/hopreach",
    planApi: "/api/hopreach/plans",
    demZoom: 11,
    demTileURLBase: "/terrain-tiles",
    propagation: {
      frequencyMhz: 868, txPowerDbm: 22, txAntennaGainDbi: 3,
      rxAntennaGainDbi: 0, rxSensitivityDbm: -124, fadeMarginDb: 20,
      antennaHeightM: 1.6, rxHeightM: 2, maxRangeKm: 100, marginGreenDb: 15,
    },
  };
})();
