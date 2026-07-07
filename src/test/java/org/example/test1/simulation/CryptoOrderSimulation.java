package org.example.test1.simulation;

import io.gatling.javaapi.core.*;
import io.gatling.javaapi.http.*;

import java.util.Iterator;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Stream;
import java.util.concurrent.ThreadLocalRandom;

import static io.gatling.javaapi.core.CoreDsl.*;
import static io.gatling.javaapi.http.HttpDsl.*;

public class CryptoOrderSimulation extends Simulation {

    HttpProtocolBuilder httpProtocol = http
        .baseUrl("http://localhost:8080")
        .acceptHeader("application/json")
        .contentTypeHeader("application/json");

    String[] cryptos = {"BTC", "ETH", "SOL", "SOQ"};
    String[] users = {"Deadm", "Alex", "Ivan", "GatlingUser"};

    Iterator<Map<String, Object>> feeder = Stream.generate((Supplier<Map<String, Object>>) () -> {
        String username = users[ThreadLocalRandom.current().nextInt(users.length)];
        String crypto = cryptos[ThreadLocalRandom.current().nextInt(cryptos.length)];
        double price = ThreadLocalRandom.current().nextDouble() < 0.1 ? 0.0 : 500.0;
        double amount = ThreadLocalRandom.current().nextDouble(0.1, 5.0);

        return Map.of(
            "username", username,
            "cryptoCurrency", crypto,
            "amount", amount,
            "price", price
        );
    }).iterator();

    ScenarioBuilder scn = scenario("Нагрузка эндпоинта создания ордеров")
        .feed(feeder)
        .exec(http("Создание ордера")
            .post("/api/orders")
            .body(StringBody("{\"username\": \"#{username}\", \"cryptoCurrency\": \"#{cryptoCurrency}\", \"amount\": #{amount}, \"price\": #{price}}"))
            .check(status().is(202))
        )
        .pause(1);

    {
        setUp(
            scn.injectOpen(
                nothingFor(2),
                rampUsers(10).during(5),
                constantUsersPerSec(30).during(20)
            )
        ).protocols(httpProtocol);
    }
}