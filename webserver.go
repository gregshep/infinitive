package main

import (
	"encoding/json"
	"encoding/hex"
	"errors"
	"net/http"
	"regexp"
	"strconv"

	"golang.org/x/net/websocket"

	"github.com/gin-gonic/gin"
	log "github.com/sirupsen/logrus"
)

func handleErrors(c *gin.Context) {
	c.Next()

	if len(c.Errors) > 0 {
		c.JSON(-1, c.Errors) // -1 == not override the current error code
	}
}

func webserver(port int) {
	r := gin.Default()
	r.Use(handleErrors) // attach error handling middleware

	api := r.Group("/api")

	api.GET("/tstat/settings", func(c *gin.Context) {
		tss, ok := getTstatSettings()
		if ok {
			c.JSON(200, tss)
		}
	})

	api.GET("/zones/config", func(c *gin.Context) {
		cfgZ0, ok := getZonesConfig()
		if ok {
			c.JSON(200, cfgZ0)
		}
	})

	api.GET("/zone/:zn/config", func(c *gin.Context) {
		zn, err := strconv.Atoi(c.Param("zn"))

		if  err != nil {
		} else if zn > 0 && zn <= 8 {
			cfgZN, ok := getZNConfig(zn - 1)
			if ok {
				c.JSON(200, cfgZN)
			}
		}
	})

	api.GET("/airhandler", func(c *gin.Context) {
		ah, ok := getAirHandler()
		if ok {
			c.JSON(200, ah)
		}
	})

	api.GET("/zone/1/airhandler", func(c *gin.Context) {
		ah, ok := getAirHandler()
		if ok {
			c.JSON(200, ah)
		}
	})

	api.GET("/heatpump", func(c *gin.Context) {
		hp, ok := getHeatPump()
		if ok {
			c.JSON(200, hp)
		}
	})

	api.GET("/zone/1/heatpump", func(c *gin.Context) {
		hp, ok := getHeatPump()
		if ok {
			c.JSON(200, hp)
		}
	})

	api.GET("/zone/1/vacation", func(c *gin.Context) {
		vac := TStatVacationParams{}
		ok := infinity.ReadTable(devTSTAT, &vac)
		if ok {
			c.JSON(200, vac.toAPI())
		}
	})

	api.PUT("/zone/1/vacation", func(c *gin.Context) {
		var args APIVacationConfig

		if c.Bind(&args) != nil {
			log.Printf("bind failed")
			return
		}

		params := TStatVacationParams{}
		flags := params.fromAPI(&args)

		infinity.WriteTable(devTSTAT, params, flags)

	})

	api.PUT("/zone/:zn/config", func(c *gin.Context) {
		var args TStatZoneConfig
		reqArgs := map[string]json.RawMessage{}
		zn, err := strconv.Atoi(c.Param("zn"));

		if reqBody, berr := c.GetRawData(); berr != nil || json.Unmarshal(reqBody, &args) != nil || json.Unmarshal(reqBody, &reqArgs) != nil {
			log.Printf("bind failed")
		} else if err != nil || zn < 1 || zn > 8 {
			log.Printf("invalid zone numner")
		} else if _, bad := reqArgs["overrideActive"]; bad {
			c.AbortWithError(400, errors.New("overrideActive is read-only"))
			return
		} else {
			params := TStatZoneParams{}
			flags := uint16(0)
			zi := zn - 1
			_, overrideReq := reqArgs["overrideDurationMins"]

			if len(args.FanMode) > 0 {
				mode, ok := stringFanModeToRaw(args.FanMode)

				if !ok {
					log.Printf("invalid fan mode name")
					return
				}

				params.ZFanMode[zi] = mode
				flags |= 0x01
			}

			if args.Hold != nil {
				if *args.Hold {
					params.ZoneHold = 0x01 << zi
				}
				flags |= 0x02
			}

			if args.HeatSetpoint > 0 {
				params.ZHeatSetpoint[zi] = args.HeatSetpoint
				flags |= 0x04
			}

			if args.CoolSetpoint > 0 {
				params.ZCoolSetpoint[zi] = args.CoolSetpoint
				flags |= 0x08
			}

			if overrideReq {
				if !writeZoneOverrideDuration(zn, args.OvrdDurationMins) {
					log.Printf("failed to write zone override duration")
					return
				}
			}

			if flags != 0 {
				log.Printf("calling WriteTableZ with flags: %d, 0x%x", zi, flags)
				if !infinity.WriteTableZ(devTSTAT, params, uint8(zi), flags) {
					// Bus write timed out/failed. Report it instead of a
					// misleading 200 so callers can retry (writes on this bus
					// drop intermittently under SAM-heartbeat load).
					c.AbortWithError(502, errors.New("thermostat write did not complete"))
					return
				}
			}

			if len(args.Mode) > 0 {
				_ = putConfig("0", "mode", args.Mode)
			}
		}
	})

	api.GET("/raw/:device/:table", func(c *gin.Context) {
		matched, _ := regexp.MatchString("^[a-f0-9]{4}$", c.Param("device"))
		if !matched {
			c.AbortWithError(400, errors.New("name must be a 4 character hex string"))
			return
		}
		matched, _ = regexp.MatchString("^[a-f0-9]{6}$", c.Param("table"))
		if !matched {
			c.AbortWithError(400, errors.New("table must be a 6 character hex string"))
			return
		}

		d, _ := strconv.ParseUint(c.Param("device"), 16, 16)
		a, _ := hex.DecodeString(c.Param("table"))
		var addr InfinityTableAddr
		copy(addr[:], a[0:3])
		raw := InfinityProtocolRawRequest{&[]byte{}}

		success := infinity.Read(uint16(d), addr, raw)

		if success {
			c.JSON(200, gin.H{"response": hex.EncodeToString(*raw.data)})
		} else {
			c.AbortWithError(504, errors.New("timed out waiting for response"))
		}
	})

	// PUT /api/raw/:device/:table — write arbitrary bytes to a table on a device.
	// Body: hex-encoded bytes for the 3-byte addr prefix (zflag + 2-byte flags)
	// followed by the struct payload. Useful for reverse-engineering newer
	// firmware tables. Returns 200 if the device ACKed the WRITE, 504 on timeout.
	api.PUT("/raw/:device/:table", func(c *gin.Context) {
		matched, _ := regexp.MatchString("^[a-f0-9]{4}$", c.Param("device"))
		if !matched {
			c.AbortWithError(400, errors.New("device must be a 4 character hex string"))
			return
		}
		matched, _ = regexp.MatchString("^[a-f0-9]{6}$", c.Param("table"))
		if !matched {
			c.AbortWithError(400, errors.New("table must be a 6 character hex string"))
			return
		}

		body, err := c.GetRawData()
		if err != nil {
			c.AbortWithError(400, err)
			return
		}
		// Trim whitespace including newlines
		bodyStr := string(body)
		clean := make([]byte, 0, len(bodyStr))
		for i := 0; i < len(bodyStr); i++ {
			b := bodyStr[i]
			if b != ' ' && b != '\n' && b != '\r' && b != '\t' {
				clean = append(clean, b)
			}
		}
		payload, err := hex.DecodeString(string(clean))
		if err != nil {
			c.AbortWithError(400, errors.New("body must be a hex string (whitespace ignored)"))
			return
		}
		if len(payload) < 3 {
			c.AbortWithError(400, errors.New("body must include the 3-byte addr prefix (zflag + 2-byte flags) and at least 0 struct bytes"))
			return
		}

		d, _ := strconv.ParseUint(c.Param("device"), 16, 16)
		tbl, _ := hex.DecodeString(c.Param("table"))
		addrPrefix := payload[0:3]
		structBytes := payload[3:]

		log.Infof("raw write: dst=%04x table=%02x%02x%02x addrPrefix=%x struct=%x", d, tbl[0], tbl[1], tbl[2], addrPrefix, structBytes)
		success := infinity.Write(uint16(d), tbl, addrPrefix, structBytes)

		if success {
			c.JSON(200, gin.H{"status": "ok"})
		} else {
			c.AbortWithError(504, errors.New("timed out waiting for response"))
		}
	})

	api.GET("/ws", func(c *gin.Context) {
		h := websocket.Handler(attachListener)
		h.ServeHTTP(c.Writer, c.Request)
	})

	r.StaticFS("/ui", assetFS())

	r.GET("/", func(c *gin.Context) {
		c.Redirect(http.StatusMovedPermanently, "ui")
	})

	r.Run(":" + strconv.Itoa(port)) // listen and server on 0.0.0.0:8080
}

func attachListener(ws *websocket.Conn) {
	listener := &EventListener{make(chan []byte, 32)}

	defer func() {
		Dispatcher.deregister <- listener
		log.Printf("closing websocket")
		err := ws.Close()
		if err != nil {
			log.Println("error on ws close:", err.Error())
		}
	}()

	Dispatcher.register <- listener

	// log.Printf("dumping cached data")
	for source, data := range wsCache.cacheMap {
		ws.Write(serializeEvent(source, data))
	}

	// wait for events
	for {
		select {
		case message, ok := <-listener.ch:
			if !ok {
				log.Printf("read from listener.ch was not okay")
				return
			} else {
				_, err := ws.Write(message)
				if err != nil {
					log.Printf("error on websocket write: %s", err.Error())
					return
				}
			}
		}
	}
}
