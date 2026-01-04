
/world/New()
	bbdes_init("127.0.0.1:3344")
	bbdes_push_window_data("127.0.0.1", "0", "main_browser", json_encode(alist(
		"S1" = "S1",
		"N2" = 2,
		"L3" = list("L3-1", "L3-2"),
		"A4" = alist("A4-1" = "A4-1", "A4-2" = "A4-2"),
	)))
	return ..()

/world/Del()
	bbdes_shutdown()
	return ..()
