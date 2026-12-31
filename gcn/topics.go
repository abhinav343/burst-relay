package gcn

// DefaultTopics are the alerts worth waking up for, and the heartbeat. NASA
// sends many more, such as where each satellite points next.
var DefaultTopics = []string{
	"gcn.heartbeat",
	"gcn.circulars",
	"igwn.gwalert",

	"gcn.notices.adapt.alert",
	"gcn.notices.boom.alert",
	"gcn.notices.chime.frb",
	"gcn.notices.dsa110.frb",
	"gcn.notices.einstein_probe.wxt.alert",
	"gcn.notices.icecube.gold_bronze_track_alerts",
	"gcn.notices.icecube.lvk_nu_track_search",
	"gcn.notices.maxi.gsc.known",
	"gcn.notices.maxi.gsc.unknown",
	"gcn.notices.snews2.coincidence",
	"gcn.notices.superk.sn_alert",
	"gcn.notices.svom.voevent.eclairs",
	"gcn.notices.svom.voevent.grm",
	"gcn.notices.svom.voevent.mxt",
	"gcn.notices.swift.bat.guano",

	// Fermi and most Swift alerts still come only in the older XML format.
	"gcn.classic.voevent.FERMI_GBM_ALERT",
	"gcn.classic.voevent.FERMI_GBM_FLT_POS",
	"gcn.classic.voevent.FERMI_GBM_GND_POS",
	"gcn.classic.voevent.FERMI_GBM_FIN_POS",
	"gcn.classic.voevent.FERMI_GBM_POS_TEST", // several a day: proof that the line works
	"gcn.classic.voevent.FERMI_LAT_OFFLINE",
	"gcn.classic.voevent.FERMI_LAT_GND",
	"gcn.classic.voevent.SWIFT_BAT_GRB_POS_ACK",
	"gcn.classic.voevent.SWIFT_BAT_QL_POS",
	"gcn.classic.voevent.SWIFT_XRT_POSITION",
	"gcn.classic.voevent.SWIFT_UVOT_POS",
	"gcn.classic.voevent.IPN_POS",
	"gcn.classic.voevent.AMON_NU_EM_COINC",
	"gcn.classic.voevent.ICECUBE_CASCADE",
	"gcn.classic.voevent.HAWC_BURST_MONITOR",
}
