
import util
import random
import sys
import json
import asyncio
import analysis
import os


def getHosts(config):
    if config["randomize_hosts"] == True:
        return [f"h{n}" for n in random.sample(range(1, 17), 2)]
    else:
        return [config["source"], config["sink"]]

def test(config):
    progress = 0
    amount_of_tests = config["repetitions"] * (config["flow_rate_range"][1] - config["flow_rate_range"][0])
    tester = util.NetworkTest(l1_bw=config["l1_bw"], l2_bw=config["l2_bw"], l3_bw=config["l3_bw"], delay=config["delay"])
    results = []
    
    for rep in range(config["repetitions"]):
        results_flow_rates = []
        for flow_rate in range(*config["flow_rate_range"]):
            source, sink = getHosts(config)
            results_flow_rates.append(asyncio.run(tester.genDCTraffic(source, sink, config["flow_type"], flow_rate, config["test_time"])))
            progress += 1
            print(f"Progress: {progress}/{amount_of_tests}")
        results.append(results_flow_rates)
    
    tester.cleanup()
    return analysis.analyze(results)

if __name__ == '__main__':
    with open("config.json", "r") as f:
        config = json.load(f)
    with open("saved_results.json", "r") as f:
        saved_results = json.load(f)
    if len(sys.argv) == 3 and sys.argv[1] == '-p':
        analysis.plotResults(saved_results, sys.argv[2])
    elif len(sys.argv) == 1:
        results = test(config)
        analysis.displayResults(results)
        analysis.saveResults(results, saved_results, config)
    else:
        print("[Usage]\n\n sudo python3 dc.py <flags>\n\n[flags]\n\n-p <Data_entry_name>\t(Include this flag to plot an entry in data.json)")
        sys.exit(1)