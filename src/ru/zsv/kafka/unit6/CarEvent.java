package ru.zsv.kafka.unit6;

import java.time.OffsetDateTime;

public class CarEvent {

    private String event_id;

    public String getEvent_id() {
        return event_id;
    }

    public void setEvent_id(String event_id) {
        this.event_id = event_id;
    }

    public String getEvent_type() {
        return event_type;
    }

    public void setEvent_type(String event_type) {
        this.event_type = event_type;
    }

    public OffsetDateTime getEvent_time() {
        return event_time;
    }

    public void setEvent_time(OffsetDateTime event_time) {
        this.event_time = event_time;
    }

    private String event_type;
    private OffsetDateTime event_time;
    private Car car;
    private Owner owner;

    public CarEvent() {
    }

    public Car getCar() {
        return car;
    }

    public void setCar(Car car) {
        this.car = car;
    }

    public Owner getOwner() {
        return owner;
    }

    public void setOwner(Owner owner) {
        this.owner = owner;
    }

    public static class Car {
        private String vin;
        private String make;
        private String model;
        private Integer year;
        private String body_type;

        public String getBody_type() {
            return body_type;
        }

        public void setBody_type(String body_type) {
            this.body_type = body_type;
        }

        public String getFuel_type() {
            return fuel_type;
        }

        public void setFuel_type(String fuel_type) {
            this.fuel_type = fuel_type;
        }

        private String color;
        private String fuel_type;
        private Integer mileage_km;

        public Integer getMileage_km() {
            return mileage_km;
        }

        public void setMileage_km(Integer mileage_km) {
            this.mileage_km = mileage_km;
        }

        public Car() {
        }

        public String getVin() {
            return vin;
        }

        public void setVin(String vin) {
            this.vin = vin;
        }

        public String getMake() {
            return make;
        }

        public void setMake(String make) {
            this.make = make;
        }

        public String getModel() {
            return model;
        }

        public void setModel(String model) {
            this.model = model;
        }

        public Integer getYear() {
            return year;
        }

        public void setYear(Integer year) {
            this.year = year;
        }

        public String getColor() {
            return color;
        }

        public void setColor(String color) {
            this.color = color;
        }

    }

    public static class Owner {
        private String owner_id;

        public String getOwner_id() {
            return owner_id;
        }

        public void setOwner_id(String owner_id) {
            this.owner_id = owner_id;
        }

        private String full_name;

        public Owner() {
        }

        public String getFull_name() {
            return full_name;
        }

        public void setFull_name(String full_name) {
            this.full_name = full_name;
        }
    }

}