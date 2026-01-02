
/world/New()
	world.log = "world.log"
	bbdes_init("127.0.0.1:3344")
	return ..()

/world/Del()
	bbdes_shutdown()
	return ..()
