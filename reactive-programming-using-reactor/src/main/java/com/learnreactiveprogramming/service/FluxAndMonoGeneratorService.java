package com.learnreactiveprogramming.service;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.function.Function;

public class FluxAndMonoGeneratorService {
    public static void main(String[] args) {
        FluxAndMonoGeneratorService fluxAndMonoGeneratorService = new FluxAndMonoGeneratorService();
        fluxAndMonoGeneratorService.namesFlux()
                .subscribe(name -> {
                    System.out.println("Name is : " + name);
                });

        fluxAndMonoGeneratorService.namesMono()
                .subscribe(name -> {
                    System.out.println("Mono Name is : " + name);
                });

        fluxAndMonoGeneratorService.namesFluxMap(3)
                .subscribe(name -> {
                    System.out.println("Uppercase Name is : " + name);
                });

        fluxAndMonoGeneratorService.namesFluxFlatMap(3)
                .subscribe(name -> {
                    System.out.println("Flattened Map is : " + name);
                });

        fluxAndMonoGeneratorService.namesFluxFlatMapAsync(3)
                .subscribe(name -> {
                    System.out.println("Flattened Map with delay is : " + name);
                });

        fluxAndMonoGeneratorService.namesMonoFlatMap(3)
                .subscribe(name -> {
                    System.out.println("Mono Flattened Map is : " + name);
                });

        fluxAndMonoGeneratorService.exploreConcat()
                .subscribe(name -> {
                    System.out.println("Concat : " + name);
                });
    }

    public Flux<String> namesFlux() {
        return Flux.fromIterable(
                List.of("alex", "ben", "chloe")//db or remote service call
        ).log();
    }

    public Flux<String> namesFluxMap(int stringLength) {
        return Flux.fromIterable(
                List.of("alex", "ben", "chloe")
        )
                .filter(data -> data.length() > stringLength)
                .map(String::toUpperCase)
                .map(data -> data.length() + " - " + data)
                .log();
    }

    public Flux<String> namesFluxFlatMap(int stringLength) {
        return Flux.fromIterable(
                List.of("alex", "ben", "chloe")
        )
                .filter(data -> data.length() > stringLength)
                .map(String::toUpperCase)
                .flatMap(this::splitString)
                .log();
    }

    public Flux<String> namesFluxTransform(int stringLength) {

        Function<Flux<String>, Flux<String>> filterMap = name -> name
                .filter(data -> data.length() > stringLength)
                .map(String::toUpperCase);
        return Flux.fromIterable(
                        List.of("alex", "ben", "chloe")
                )
                .transform(filterMap)
                .flatMap(this::splitString)
                .defaultIfEmpty("default")
                .log();
    }

    public Flux<String> namesFluxTransformSwitchIfEmpty(int stringLength) {

        Function<Flux<String>, Flux<String>> filterMap = name -> name
                .filter(data -> data.length() > stringLength)
                .map(String::toUpperCase)
                .flatMap(this::splitString);

        var flux = Flux.just("default")
                .transform(filterMap);

        return Flux.fromIterable(
                        List.of("alex", "ben", "chloe")
                )
                .transform(filterMap)

                .switchIfEmpty(flux)
                .log();
    }

    public Flux<String> namesFluxFlatMapAsync(int stringLength) {
        return Flux.fromIterable(
                List.of("alex", "ben", "chloe")
        )
                .filter(data -> data.length() > stringLength)
                .map(String::toUpperCase)
                .flatMap(this::splitStringWithDelay)
                .log();
    }

    public Flux<String> namesFluxConcatMap(int stringLength) {
        return Flux.fromIterable(
                List.of("alex", "ben", "chloe")
        )
                .filter(data -> data.length() > stringLength)
                .map(String::toUpperCase)
                .concatMap(this::splitStringWithDelay)
                .log();
    }

    public Flux<String> exploreConcat() {
        var abcFlux = Flux.just("A", "B", "C");
        var defFlux = Flux.just("D", "E", "F");
        return Flux.concat(abcFlux, defFlux).log();
    }

    public Flux<String> exploreMerge() {
        var abcFlux = Flux.just("A", "B", "C")
                .delayElements(Duration.ofMillis(100));
        var defFlux = Flux.just("D", "E", "F")
                .delayElements(Duration.ofMillis(125));
        return Flux.merge(abcFlux, defFlux).log();
    }

    public Flux<String> exploreMergeWith() {
        var abcFlux = Flux.just("A", "B", "C")
                .delayElements(Duration.ofMillis(100));
        var defFlux = Flux.just("D", "E", "F")
                .delayElements(Duration.ofMillis(125));
        return abcFlux.mergeWith(defFlux).log();
    }

    public Flux<String> exploreMergeWithMono() {
        var aMono = Mono.just("A");
        var bMono = Mono.just("B");
        return aMono.mergeWith(bMono).log();
    }

    public Flux<String> exploreConcatWith() {
        var abcFlux = Flux.just("A", "B", "C");
        var defFlux = Flux.just("D", "E", "F");
        return abcFlux.concatWith(defFlux).log();
    }

    public Flux<String> exploreConcatWithMono() {
        var abcFlux = Mono.just("A");
        var defFlux = Mono.just("B");
        return abcFlux.concatWith(defFlux).log();
    }

    public Flux<String> splitString(String name) {
        var charArray = name.split("");
        return Flux.fromArray(charArray);
    }

    public Flux<String> splitStringWithDelay(String name) {
        var charArray = name.split("");
//        var delay = new Random().nextInt(1000);
        var delay = 1000;
        return Flux.fromArray(charArray)
                .delayElements(Duration.ofMillis(delay));
    }

    public Mono<String> namesMono() {
        return Mono.just("alex").log();
    }

    public Mono<String> namesMonoMapFilter(int stringLength) {
        return Mono.just("alex")
                .map(String::toUpperCase)
                .filter(data -> data.length() > stringLength)
                .log();
    }

    public Mono<List<String>> namesMonoFlatMap(int stringLength) {
        return Mono.just("alex")
                .map(String::toUpperCase)
                .filter(data -> data.length() > stringLength)
//                .flatMap(data -> Mono.just(List.of(data.split(""))))
                .flatMap(this::splitStringMono)
                .log();
    }

    public Flux<String> namesMonoFlatMapMany(int stringLength) {
        return Mono.just("alex")
                .map(String::toUpperCase)
                .filter(data -> data.length() > stringLength)
//                .flatMap(data -> Mono.just(List.of(data.split(""))))
                .flatMapMany(this::splitString)
                .log();
    }

    private Mono<List<String>> splitStringMono(String s) {
        var charArray = s.split("");
        Mono<List<String>> listMono = Mono.just(List.of(charArray));
        return listMono;
    }

    public Flux<String> namesFlux_immutable() {
        var namesFlux = Flux.fromIterable(
                List.of("alex", "ben", "chloe")//db or remote service call
        ).log();
        namesFlux.map(String::toUpperCase);
        return namesFlux;
    }
}
